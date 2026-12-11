"""Earnings calendar sync — daily at 00:00 US Eastern.

Calls tradebot ``POST /bot/inner/earnings/sync``, which pulls the next 30 days of US/HK
earnings from FMP, adds company names and an LLM insight per new record, and
upserts table ``us_earnings_calendar``. The frontend page reads it through
``GET /bot/api/ops/earnings``. Records that already have an insight are
skipped, so daily runs only process new entries.

The start_date carries America/New_York, so the run stays at local midnight
across daylight saving.
"""
import pendulum
from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator

with DAG(
    "earnings_calendar_sync",
    catchup=False,
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    schedule_interval="0 0 * * *",
    max_active_runs=1,
    default_args={
        "owner": "xuwenzhe",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=10),
    },
    tags=["tradebot", "earnings", "daily"],
) as earnings_calendar_sync:
    SimpleHttpOperator(
        task_id="sync_earnings",
        method="POST",
        http_conn_id="tradebot",
        endpoint="/bot/inner/earnings/sync",
        # The sync runs inside the request; a first full run generates an
        # insight for every record in the 30-day window.
        extra_options={"timeout": 3600},
        execution_timeout=pendulum.duration(minutes=70),
        response_check=lambda response: response.json().get("code") == 200,
        log_response=True,
    )
