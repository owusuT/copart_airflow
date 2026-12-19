from contextlib import closing
from datetime import date, timedelta
import logging

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from copart_pipeline import YARDS, collect_yard, ensure_schema, save_yard


@dag(
    dag_id="copart_scraping_pipeline",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2024, 1, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    params={"auction_date": Param(None, type=["null", "string"], format="date")},
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(minutes=30)},
)
def copart_pipeline():
    @task
    def prepare_yards():
        context = get_current_context()
        day = context["params"]["auction_date"] or context["data_interval_end"].in_timezone(
            "America/New_York"
        ).date().isoformat()
        date.fromisoformat(day)
        with closing(PostgresHook(postgres_conn_id="postgres_default").get_conn()) as conn:
            ensure_schema(conn)
        return [{"yard_id": yard, "location": name, "auction_date": day}
                for yard, name in YARDS.items()]

    @task(max_active_tis_per_dag=2)
    def process_yard(yard):
        rows = collect_yard(yard)
        with closing(PostgresHook(postgres_conn_id="postgres_default").get_conn()) as conn:
            count = save_yard(conn, yard, rows)
        return {"yard": yard["location"], "date": yard["auction_date"], "committed": count}

    @task
    def report(results):
        total = 0
        for result in results:
            logging.info("%s %s: %d committed", result["date"], result["yard"], result["committed"])
            total += result["committed"]
        logging.info("Total lots committed: %d", total)

    report(process_yard.expand(yard=prepare_yards()))


dag = copart_pipeline()
