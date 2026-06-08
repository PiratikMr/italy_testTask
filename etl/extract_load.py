"""Extract + Load в raw.* ClickHouse: факты продаж и план из исходного Excel.

Сама трансформация делается SQL внутри ClickHouse (sql/transform.sql).

    python etl/extract_load.py --pipeline   # DDL + load + transform + DQ
    python etl/extract_load.py              # только load в raw
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
XLSX_PATH = PROJECT_DIR / "Тестовое задание data инженер italy.xlsx"
SQL_DIR = PROJECT_DIR / "sql"

FACT_SHEETS = {
    "факт 02 2025": "факт 02 2025",
    "факт 02 2026": "факт 02 2026",
}
PLAN_SHEET = "план 02 2026"

RAW_FACT_COLUMNS = [
    "accounting_day", "check_number", "open_time", "open_hour",
    "close_time", "close_hour", "dish", "dish_category", "order_type",
    "dish_qty", "guest_count", "amount_with_discount", "_source_file", "_row_num",
]
RAW_PLAN_COLUMNS = ["accounting_day", "metric", "channel", "value", "_source_file"]


def _to_str(value) -> str:
    if value is None:
        return ""
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat(sep=" ")
    return str(value)


def extract_facts(path: Path = XLSX_PATH) -> list[tuple]:
    import openpyxl

    wb = openpyxl.load_workbook(path, data_only=True, read_only=True)
    rows: list[tuple] = []
    row_num = 0  # детерминированный номер строки источника (суррогатный ключ)
    for sheet, source_label in FACT_SHEETS.items():
        ws = wb[sheet]
        for i, raw in enumerate(ws.iter_rows(values_only=True)):
            if i == 0 or raw[0] is None:
                continue
            row_num += 1
            rows.append((*(_to_str(c) for c in raw[:12]), source_label, row_num))
    wb.close()
    return rows


def extract_plan(path: Path = XLSX_PATH) -> list[tuple]:
    import openpyxl

    wb = openpyxl.load_workbook(path, data_only=True, read_only=True)
    rows = list(wb[PLAN_SHEET].iter_rows(values_only=True))
    wb.close()

    header = rows[1]  # вторая строка - заголовки колонок
    day_col = header.index("Учетный день")
    total_col = header.index("План на день")
    channel_cols = []
    c = total_col + 1
    while c < len(header) and header[c]:
        channel_cols.append(c)
        c += 1

    out: list[tuple] = []
    for row in rows[2:]:
        day = row[day_col]
        if not isinstance(day, (dt.datetime, dt.date)):
            continue  # строка "Итого" и пустые
        day_s = _to_str(day)
        out.append((day_s, "plan_total", "ВСЕГО", _to_str(row[total_col]), PLAN_SHEET))
        for col in channel_cols:
            out.append((day_s, "plan_revenue", header[col], _to_str(row[col]), PLAN_SHEET))
    return out


def get_client():
    import clickhouse_connect

    return clickhouse_connect.get_client(
        host=os.getenv("CH_HOST", "localhost"),
        port=int(os.getenv("CH_PORT", "8123")),
        username=os.getenv("CH_USER", "default"),
        password=os.getenv("CH_PASSWORD", ""),
    )


def split_statements(text: str) -> list[str]:
    # убираем строки-комментарии, затем режем по ';'
    sql = "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("--"))
    return [s.strip() for s in sql.split(";") if s.strip()]


def run_sql_file(client, path: Path) -> None:
    for stmt in split_statements(path.read_text(encoding="utf-8")):
        client.command(stmt)


def load_raw(client) -> dict[str, int]:
    facts = extract_facts()
    plan = extract_plan()

    client.command("TRUNCATE TABLE IF EXISTS raw.fact_sales")
    client.command("TRUNCATE TABLE IF EXISTS raw.plan")
    client.insert("raw.fact_sales", facts, column_names=RAW_FACT_COLUMNS)
    client.insert("raw.plan", plan, column_names=RAW_PLAN_COLUMNS)
    return {"fact_rows": len(facts), "plan_rows": len(plan)}


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract+Load в raw.* ClickHouse")
    parser.add_argument("--pipeline", action="store_true",
                        help="прогнать DDL -> load -> transform -> DQ")
    args = parser.parse_args()

    client = get_client()

    if args.pipeline:
        run_sql_file(client, SQL_DIR / "ddl.sql")

    stats = load_raw(client)
    print(f"loaded: fact={stats['fact_rows']}, plan={stats['plan_rows']}")

    if args.pipeline:
        run_sql_file(client, SQL_DIR / "transform.sql")
        for stmt in split_statements((SQL_DIR / "dq_checks.sql").read_text(encoding="utf-8")):
            print(client.query(stmt).result_rows)


if __name__ == "__main__":
    main()
