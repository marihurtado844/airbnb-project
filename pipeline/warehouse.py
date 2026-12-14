"""Load a validated snapshot into the persistent DuckDB warehouse."""

import duckdb

from pipeline.monitoring import monitored_task
from pipeline.utils import PROJECT_ROOT, WAREHOUSE_FILE, snapshot_dirs

SCHEMA_FILE = PROJECT_ROOT / "sql" / "create_tables.sql"
LOAD_FILE = PROJECT_ROOT / "sql" / "load_snapshot.sql"


@monitored_task
def snapshot_is_loaded(snapshot_date: str) -> bool:
    if not WAREHOUSE_FILE.exists():
        return False

    with duckdb.connect(str(WAREHOUSE_FILE), read_only=True) as con:
        if not con.execute("""
            SELECT count(*) FROM information_schema.tables
            WHERE table_schema = 'main' AND table_name = 'processed_snapshots'
        """).fetchone()[0]:
            return False
        return con.execute(
            """
            SELECT EXISTS (
                SELECT 1 FROM processed_snapshots
                WHERE snapshot_date = ? AND status = 'success'
            )
        """,
            [snapshot_date],
        ).fetchone()[0]


@monitored_task
def load_warehouse(snapshot_date: str, run_id: str) -> dict:
    curated = snapshot_dirs(snapshot_date)["curated"]
    WAREHOUSE_FILE.parent.mkdir(parents=True, exist_ok=True)

    with duckdb.connect(str(WAREHOUSE_FILE)) as con:
        con.execute("BEGIN")
        con.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
        con.execute("SET VARIABLE snapshot_date = CAST(? AS DATE)", [snapshot_date])
        for table in ("neighbourhoods", "listings", "calendar", "reviews"):
            con.execute(
                f"SET VARIABLE {table}_path = ?", [str(curated / f"{table}.parquet")]
            )
            con.execute(f"""
                CREATE TEMP VIEW curated_{table} AS
                SELECT * FROM read_parquet(getvariable('{table}_path'))
            """)

        con.execute(LOAD_FILE.read_text(encoding="utf-8"))
        counts = {}
        for table, source in (
            ("dim_listing", "listings"),
            ("fact_availability", "calendar"),
            ("fact_review", "reviews"),
        ):
            actual, expected = con.execute(
                f"""
                SELECT (SELECT count(*) FROM {table} WHERE snapshot_date = ?),
                       (SELECT count(*) FROM curated_{source})
            """,
                [snapshot_date],
            ).fetchone()
            if actual != expected or actual == 0:
                raise ValueError(
                    f"{table}: loaded {actual} rows, expected {expected} nonzero rows"
                )
            counts[table] = actual
        con.execute(
            """
            INSERT OR REPLACE INTO processed_snapshots
            VALUES (?, ?, now(), 'success')
        """,
            [snapshot_date, run_id],
        )
        con.execute("COMMIT")
    return counts
