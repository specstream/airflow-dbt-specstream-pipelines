"""Airflow DAG: SpecStream ready lists into your warehouse every day, for the dbt models in dbt/ to shape.

Each list in LISTS is fetched and appended to raw.specstream_rows (page, row_id, payload, loaded_at), skipping rows
the table holds. With no key, or SPECSTREAM_MAX_CENTS at 0, each run loads the list's 10 newest rows for free. With a
key and a budget, each run reads the rows dated in the last SPECSTREAM_SINCE_DAYS days (90 by default): a row your key
has not had costs 5 cents, a row it had comes again free, so a retry or an overlapping window never pays twice and
ON CONFLICT keeps one copy.

Airflow Variables (or environment variables of the same name):
    SPECSTREAM_API_KEY       Agents & API at https://specstream.ai/workspace (keep it in a secrets backend)
    SPECSTREAM_MAX_CENTS     the most each list may cost per run; 0 loads the free sample
    SPECSTREAM_SINCE_DAYS    how many days back each run reads (default 90)
Connection:
    specstream_warehouse     a Postgres connection (AIRFLOW_CONN_SPECSTREAM_WAREHOUSE=postgresql://...)
"""

from __future__ import annotations

import os
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

try:  # Airflow 3
    from airflow.sdk import Variable, dag, task
except ImportError:  # Airflow 2
    from airflow.decorators import dag, task
    from airflow.models import Variable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from specstream_ingest import fetch_rows, records  # noqa: E402

# Lists with a date column (grants by Posted, funders by Latest filing, nonprofits by Ruling month); an undated
# list, such as /data/research-funding, sells whole from its page and gives only its free sample here.
LISTS = ["/data/grants", "/data/funders/cause/education", "/data/nonprofits/category/health-care/texas"]
CONN_ID = "specstream_warehouse"

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE TABLE IF NOT EXISTS raw.specstream_rows (
    page      text        NOT NULL,
    row_id    text        NOT NULL,
    payload   jsonb       NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (page, row_id)
);
"""


def _setting(name: str, default: str) -> str:
    try:
        value = Variable.get(name, None)  # positional: Airflow 2 calls it default_var, Airflow 3 default
    except Exception:  # no metadata database, as in a local parse
        value = None
    return value if value not in (None, "") else os.environ.get(name, default)


@dag(
    dag_id="specstream_ready_lists",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["specstream", "ingest"],
    doc_md=__doc__,
)
def specstream_ready_lists():
    @task
    def create_table() -> None:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        PostgresHook(postgres_conn_id=CONN_ID).run(DDL)

    @task(retries=2)
    def fetch(page: str) -> list[list[str]]:
        since = (date.today() - timedelta(days=int(_setting("SPECSTREAM_SINCE_DAYS", "90")))).isoformat()
        rows = fetch_rows(
            page,
            max_cents=int(_setting("SPECSTREAM_MAX_CENTS", "0")),
            since=since,
            key=_setting("SPECSTREAM_API_KEY", ""),
        )
        print(f"{page}: {len(rows)} rows fetched")
        return [list(r) for r in records(page, rows)]

    @task
    def load(batches: list[list[list[str]]]) -> int:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        sql = "INSERT INTO raw.specstream_rows (page, row_id, payload) VALUES (%s, %s, %s::jsonb) ON CONFLICT DO NOTHING"
        rows = [tuple(r) for batch in batches for r in batch]
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.executemany(sql, rows)
            conn.commit()
        print(f"{len(rows)} rows offered, new ones kept")
        return len(rows)

    fetched = fetch.expand(page=LISTS)
    create_table() >> fetched
    load(fetched)


specstream_ready_lists()
