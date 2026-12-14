"""Discover and load the latest Madrid snapshot, or explicitly reload one date.

Each task runs with the retries and the timeout of docs/orchestration_plan.md
(section 5), the same rules the Airflow DAG uses.
"""

import argparse
import re
import sys
import threading
import time
from datetime import date

import requests

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

from pipeline.alerts import send_alert
from pipeline.ingestion import download_files, validate_raw
from pipeline.integration import aggregate_all, transform_clean, validate_curated
from pipeline.monitoring import (
    check_freshness,
    check_rejections,
    monitored_run,
    monitored_task,
)
from pipeline.utils import LOGS_DIR, get_logger, load_config
from pipeline.warehouse import load_warehouse, snapshot_is_loaded

log = get_logger("run_daily")

TASK_TIMEOUT_SECONDS = 60 * 60
RETRY_DELAY_SECONDS = 5 * 60  # doubles after each failed attempt
RETRIES = {
    "discover_snapshot": 3,
    "download_files": 3,
    "validate_raw": 0,  # bad data will not fix itself
    "transform_clean": 1,
    "aggregate_all": 1,
    "validate_curated": 0,
    "load_warehouse": 2,
}


class TaskTimeout(Exception):
    pass


def _call_with_timeout(func, args: tuple, timeout: float):
    """Run func in a daemon thread and give up after `timeout` seconds.

    A thread cannot be killed, so a task that times out keeps running until the
    process exits. That is why a timeout is never retried: the run fails at once
    and the process ends, which stops the thread. An unfinished warehouse load
    is never committed, so DuckDB discards it.
    """
    outcome = {}

    def target():
        try:
            outcome["value"] = func(*args)
        except Exception as exc:  # noqa: BLE001 - re-raised in the calling thread
            outcome["error"] = exc

    thread = threading.Thread(target=target, name=func.__name__, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        raise TaskTimeout(
            f"{func.__name__} did not finish within {timeout / 60:.0f} minutes"
        )
    if "error" in outcome:
        raise outcome["error"]
    return outcome["value"]


def _is_permanent(exc: Exception) -> bool:
    """A 4xx answer (except 429 Too Many Requests) will not change on a retry."""
    response = getattr(exc, "response", None)
    return (
        isinstance(exc, requests.HTTPError)
        and response is not None
        and 400 <= response.status_code < 500
        and response.status_code != 429
    )


def run_task(
    run: dict,
    func,
    *args,
    timeout: float = TASK_TIMEOUT_SECONDS,
    retry_delay: float = RETRY_DELAY_SECONDS,
):
    """Run one task with its retries and timeout. Raises once it has no attempts left."""
    name = func.__name__
    retries = RETRIES.get(name, 0)
    for attempt in range(retries + 1):
        try:
            return _call_with_timeout(func, args, timeout)
        except TaskTimeout:
            run["failed_task"] = name
            run["tasks"][name] = {"status": "timeout", "seconds": timeout}
            raise
        except Exception as exc:
            if attempt == retries or _is_permanent(exc):
                raise
            delay = retry_delay * 2**attempt
            log.warning(
                "%s: attempt %d of %d failed (%s), retrying in %.0f s",
                name,
                attempt + 1,
                retries + 1,
                type(exc).__name__,
                delay,
            )
            time.sleep(delay)


@monitored_task
def discover_snapshot() -> str:
    config = load_config()
    response = requests.get(config["index_url"], timeout=60)
    response.raise_for_status()
    pattern = (
        rf"""{re.escape(config["base_url"])}/(\d{{4}}-\d{{2}}-\d{{2}})/([^"'<>\s?]+)"""
    )
    published = {}
    for value, path in re.findall(pattern, response.text):
        published.setdefault(date.fromisoformat(value), set()).add(path)

    if not published:
        raise RuntimeError("The Inside Airbnb index lists no Madrid snapshots")
    latest = max(published)
    missing = set(config["files"].values()) - published[latest]
    if missing:
        raise RuntimeError(
            f"Madrid snapshot {latest} is missing links for {sorted(missing)}"
        )
    return latest.isoformat()


def try_lock(file) -> bool:
    """Take an exclusive lock on an open file without waiting.

    The operating system releases it when the process ends, even after a crash.
    """
    try:
        if sys.platform == "win32":
            file.seek(0)
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--force-snapshot-date", type=date.fromisoformat, metavar="YYYY-MM-DD"
    )
    args = parser.parse_args()
    forced = args.force_snapshot_date.isoformat() if args.force_snapshot_date else None

    with (LOGS_DIR / "daily.lock").open("a+") as lock:
        if not try_lock(lock):
            # Runs take minutes, so a lock still held at the next run usually means
            # an earlier run is stuck, and every later run would be skipped too.
            send_alert(
                "WARNING",
                "run skipped: another run holds the lock",
                "if no run is in progress, check for a stuck pipeline process",
            )
            return

        with monitored_run(forced or "latest") as run:
            snapshot = forced or run_task(run, discover_snapshot)
            run["snapshot_date"] = snapshot
            if not forced:
                check_freshness(snapshot)
                if snapshot_is_loaded(snapshot):
                    run["outcome"] = "already_loaded"
                    log.info("Snapshot %s is already loaded", snapshot)
                    return

            run_task(run, download_files, snapshot)
            run_task(run, validate_raw, snapshot)
            counts = run_task(run, transform_clean, snapshot)
            check_rejections(counts)
            run_task(run, aggregate_all, snapshot)
            run_task(run, validate_curated, snapshot)
            run["warehouse_rows"] = run_task(
                run, load_warehouse, snapshot, run["run_id"]
            )
            run["outcome"] = "loaded"
            log.info("Snapshot %s loaded: %s", snapshot, run["warehouse_rows"])


if __name__ == "__main__":
    main()
