"""Run monitoring: task timings, run history and the alert rules.

    @monitored_task           logs the start, end and duration of a task, and the
                              full error if it fails
    monitored_run(snapshot)   wraps one whole run: gives it a run_id, sends a
                              CRITICAL alert if it fails and appends a summary
                              line to logs/runs.jsonl
    check_rejections(counts)  WARNING when a dataset rejects too many rows
    check_freshness(date)     WARNING when Inside Airbnb has published nothing new
                              for a long time
    airflow_failure_callback  the same CRITICAL alert, for the Airflow DAG

Design and alert rules: docs/logging_alerting.md
"""

from __future__ import annotations  # `date | None` on Python versions before 3.10

import functools
import json
import time
import uuid
from contextlib import contextmanager
from datetime import UTC, date, datetime

from pipeline import utils
from pipeline.alerts import send_alert

log = utils.get_logger("monitoring")

RUNS_FILE = utils.LOGS_DIR / "runs.jsonl"
MAX_REJECTED_SHARE = 0.01  # 1 % of the rows of one dataset
STALE_AFTER_DAYS = 120  # Inside Airbnb usually publishes Madrid every three months

_run = {"tasks": {}}  # summary of the current run


def _record_task(name: str, status: str, start: float) -> float:
    seconds = round(time.perf_counter() - start, 1)
    _run["tasks"][name] = {"status": status, "seconds": seconds}
    if status == "failed":
        _run["failed_task"] = name
    elif _run.get("failed_task") == name:  # it succeeded on a retry
        del _run["failed_task"]
    return seconds


def monitored_task(func):
    """Decorator for pipeline tasks. Failures are logged and re-raised, never hidden.

    It does not alert by itself: a task may still be retried, so the alert is sent
    once the whole run has failed (monitored_run or the Airflow callback).
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        name = func.__name__
        log.info("%s: started", name)
        start = time.perf_counter()
        try:
            result = func(*args, **kwargs)
        except Exception:
            log.exception(
                "%s: failed after %.1f s", name, _record_task(name, "failed", start)
            )
            raise
        log.info("%s: finished in %.1f s", name, _record_task(name, "success", start))
        return result

    return wrapper


@contextmanager
def monitored_run(snapshot_date: str):
    """Track one pipeline run from start to end.

    Usage:
        with monitored_run("2026-09-17"):
            download_files(...)
            ...
    """
    run_id = f"{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
    utils.set_run_id(run_id)
    _run.clear()
    _run.update(
        run_id=run_id,
        snapshot_date=snapshot_date,
        started_at=datetime.now(UTC).isoformat(timespec="seconds"),
        tasks={},
    )
    log.info("run started for snapshot %s", snapshot_date)
    start = time.perf_counter()

    try:
        yield _run
        _run["status"] = "success"
    except Exception as exc:
        _run.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        send_alert(
            "CRITICAL",
            f"run failed at {_run.get('failed_task', 'unknown task')}",
            f"snapshot {snapshot_date}, run {run_id}\n{_run['error']}",
        )
        raise
    finally:
        _run.setdefault("status", "interrupted")
        _run["seconds"] = round(time.perf_counter() - start, 1)
        RUNS_FILE.parent.mkdir(parents=True, exist_ok=True)
        with open(RUNS_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(_run, default=str) + "\n")
        log.info("run finished: %s in %.1f s", _run["status"], _run["seconds"])
        utils.set_run_id("-")


def check_rejections(counts: dict) -> dict:
    """Warn when a dataset rejects more than MAX_REJECTED_SHARE of its rows.

    `counts` is the result of integration.transform_clean. Rejected rows do not
    stop the run (they are kept in data/rejected/), but a sudden increase usually
    means the source format has changed.
    """
    shares = {
        name: c["rows_rejected"] / c["rows_read"]
        for name, c in counts.items()
        if c["rows_read"]
    }
    too_many = {
        name: share for name, share in shares.items() if share > MAX_REJECTED_SHARE
    }
    if too_many:
        send_alert(
            "WARNING",
            "high share of rejected rows",
            "\n".join(
                f"{name}: {share:.1%} rejected (limit {MAX_REJECTED_SHARE:.0%})"
                for name, share in too_many.items()
            ),
        )
    return too_many


def check_freshness(latest_snapshot: str, today: date | None = None) -> int:
    """Warn when the latest snapshot is older than STALE_AFTER_DAYS.

    The daily run would otherwise keep saying "no new snapshot" forever without
    anyone noticing that the source has stopped publishing or changed its URLs.
    The warning is repeated once a week, not every day: the date it was sent is
    stored in the run summary, so a day without a run does not skip a week.
    Returns the age in days.
    """
    today = today or datetime.now(UTC).date()
    age = (today - date.fromisoformat(latest_snapshot)).days
    last_sent = _last_stale_alert()
    if age >= STALE_AFTER_DAYS and (last_sent is None or (today - last_sent).days >= 7):
        send_alert(
            "WARNING",
            "no new snapshot",
            f"the latest Madrid snapshot ({latest_snapshot}) is {age} days old",
        )
        _run["stale_alert_sent"] = today.isoformat()
    return age


def _last_stale_alert() -> date | None:
    """Date of the last 'no new snapshot' warning, from logs/runs.jsonl."""
    if not RUNS_FILE.exists():
        return None
    last = None
    for line in RUNS_FILE.read_text(encoding="utf-8").splitlines():
        try:
            last = json.loads(line).get("stale_alert_sent") or last
        except json.JSONDecodeError:
            continue
    return date.fromisoformat(last) if last else None


def airflow_failure_callback(context: dict) -> None:
    """on_failure_callback for the DAG. Airflow calls it only after the last retry."""
    task = context["task_instance"].task_id
    send_alert(
        "CRITICAL",
        f"run failed at {task}",
        f"run {context.get('run_id')}\n{context.get('exception')}",
    )
