"""Airflow DAG: ежедневная выгрузка данных в ClickHouse DWH (ELT).

Поток: extract_source -> apply_ddl -> load_raw -> dq_raw
                                  -> refresh_dictionary -> transform -> dq_post

Подключение к ClickHouse - через CH_HOST/CH_PORT/CH_USER/CH_PASSWORD.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR))

from etl import extract_load as el

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="dwh",
    description="DWH ресторана: raw/ods/dwh/marts на ClickHouse",
    schedule="0 6 * * *",
    start_date=datetime(2026, 2, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["clickhouse", "elt"],
)
def dwh():

    @task
    def extract_source() -> None:
        # в проде здесь выгрузка из источника, в тесте источник - Excel
        assert el.XLSX_PATH.exists(), f"нет источника: {el.XLSX_PATH}"

    @task
    def apply_ddl() -> None:
        el.run_sql_file(el.get_client(), el.SQL_DIR / "ddl.sql")

    @task
    def load_raw() -> dict:
        return el.load_raw(el.get_client())

    @task
    def dq_raw(stats: dict) -> None:
        client = el.get_client()
        assert stats["fact_rows"] > 0, "raw.fact_sales пуст"
        assert stats["plan_rows"] > 0, "raw.plan пуст"
        raw_cnt = client.query("SELECT count() FROM raw.fact_sales").result_rows[0][0]
        assert raw_cnt == stats["fact_rows"], "несовпадение количества строк фактов"

    @task
    def transform() -> None:
        el.run_sql_file(el.get_client(), el.SQL_DIR / "transform.sql")

    @task
    def refresh_dictionary() -> None:
        el.get_client().command("SYSTEM RELOAD DICTIONARY dwh.dict_order_type_channel")

    @task
    def dq_post() -> None:
        client = el.get_client()
        failures: list = []
        sql = (el.SQL_DIR / "dq_checks.sql").read_text(encoding="utf-8")
        for stmt in el.split_statements(sql):
            res = client.query(stmt)
            for row in res.result_rows:
                rec = dict(zip(res.column_names, row))
                if rec.get("status") == "FAIL" and rec.get("severity") == "error":
                    failures.append(rec)
        if failures:
            raise ValueError(f"DQ FAIL (error): {failures}")

    src = extract_source()
    ddl = apply_ddl()
    stats = load_raw()
    checked = dq_raw(stats)
    refreshed = refresh_dictionary()
    t = transform()

    src >> ddl >> stats
    ddl >> refreshed
    [checked, refreshed] >> t >> dq_post()


dwh()
