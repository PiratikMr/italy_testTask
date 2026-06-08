-- DDL хранилища (ClickHouse): raw / ods / dwh / marts + словарь
-- Порядок прогона: sql/ddl.sql -> etl/extract_load.py -> sql/transform.sql -> sql/dq_checks.sql

-- RAW: сырье как есть
CREATE DATABASE IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.fact_sales
(
    accounting_day        String,
    check_number          String,
    open_time             String,
    open_hour             String,
    close_time            String,
    close_hour            String,
    dish                  String,
    dish_category         String,
    order_type            String,
    dish_qty              String,
    guest_count           String,
    amount_with_discount  String,
    _source_file          String,
    _row_num              UInt32,
    _loaded_at            DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY (accounting_day, check_number);

CREATE TABLE IF NOT EXISTS raw.plan
(
    accounting_day  String,
    metric          String,
    channel         String,
    value           String,
    _source_file    String,
    _loaded_at      DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY (accounting_day, metric, channel);

-- ODS: типизация и чистка
CREATE DATABASE IF NOT EXISTS ods;

CREATE TABLE IF NOT EXISTS ods.fact_sales
(
    accounting_day    Date,
    check_number      UInt64,
    open_time         DateTime,
    open_hour         UInt8,
    close_time        DateTime64(3),
    close_hour        UInt8,
    dish              String,
    dish_category     String,
    category_base     String,
    is_delivery_menu  UInt8,
    order_type        String,
    plan_channel      LowCardinality(String),
    line_type         LowCardinality(String),
    dish_qty          Int32,
    guest_count       Int32,
    amount            Decimal(14, 2),
    line_id           UInt64,
    _loaded_at        DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(_loaded_at)
PARTITION BY toYYYYMM(accounting_day)
ORDER BY (accounting_day, check_number, line_id);

-- DWH: словарь, широкий факт, план
CREATE DATABASE IF NOT EXISTS dwh;

CREATE TABLE IF NOT EXISTS dwh.order_type_channel_map
(
    order_type    String,
    plan_channel  String
)
ENGINE = MergeTree
ORDER BY order_type;

TRUNCATE TABLE IF EXISTS dwh.order_type_channel_map;
INSERT INTO dwh.order_type_channel_map (order_type, plan_channel) VALUES
    ('Заказ в ресторане',               'Ресторан'),
    ('Веранда',                         'Ресторан'),
    ('Банкет',                          'БАНКЕТ НАШ'),
    ('Банкет C&B',                      'Банкет C&B'),
    ('Агрегатор (Курьером)',            'Агрегатор'),
    ('Агрегатор (Самовывоз)',           'Агрегатор'),
    ('Яндекс.ультима',                  'Агрегатор'),
    ('Доставка курьером',               'Доставка'),
    ('Приложение (доставка курьером)',  'Доставка'),
    ('Сайт (доставка курьером)',        'Доставка'),
    ('Заказ с собой',                   'Самовывоз'),
    ('Самовывоз гостем',                'Самовывоз'),
    ('Приложение (самовывоз гостем)',   'Самовывоз'),
    ('Сайт (самовывоз гостем)',         'Самовывоз');

CREATE DICTIONARY IF NOT EXISTS dwh.dict_order_type_channel
(
    order_type    String,
    plan_channel  String
)
PRIMARY KEY order_type
SOURCE(CLICKHOUSE(TABLE 'order_type_channel_map' DB 'dwh'))
LAYOUT(COMPLEX_KEY_HASHED())
LIFETIME(MIN 300 MAX 600);

CREATE TABLE IF NOT EXISTS dwh.fact_sales_wide
(
    accounting_day    Date,
    year              UInt16,
    month             UInt8,
    day               UInt8,
    day_of_week       UInt8,
    is_weekend        UInt8,
    check_number      UInt64,
    open_time         DateTime,
    open_hour         UInt8,
    close_time        DateTime64(3),
    close_hour        UInt8,
    service_minutes   Int32,
    dish              String,
    dish_category     String,
    category_base     String,
    is_delivery_menu  UInt8,
    order_type        String,
    plan_channel      LowCardinality(String),
    line_type         LowCardinality(String),
    is_dish           UInt8,
    dish_qty          Int32,
    guest_count       Int32,
    amount            Decimal(14, 2),
    line_id           UInt64,
    _loaded_at        DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(_loaded_at)
PARTITION BY toYYYYMM(accounting_day)
ORDER BY (accounting_day, plan_channel, check_number, line_id);

CREATE TABLE IF NOT EXISTS dwh.fact_plan_daily
(
    accounting_day  Date,
    plan_channel    LowCardinality(String),
    plan_revenue    Decimal(16, 2),
    _loaded_at      DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(_loaded_at)
ORDER BY (accounting_day, plan_channel);

-- marts: витрины
CREATE DATABASE IF NOT EXISTS marts;

CREATE OR REPLACE VIEW marts.mart_plan_fact_daily AS
SELECT
    p.accounting_day                                             AS accounting_day,
    p.plan_channel                                               AS plan_channel,
    p.plan_revenue                                               AS plan_revenue,
    ifNull(f.fact_revenue, toDecimal64(0, 2))                    AS fact_revenue,
    ifNull(f.fact_revenue, toDecimal64(0, 2)) - p.plan_revenue   AS abs_diff,
    round(100.0 * ifNull(f.fact_revenue, toDecimal64(0, 2)) / nullIf(p.plan_revenue, 0), 1) AS pct_completion
FROM dwh.fact_plan_daily AS p
LEFT JOIN
(
    SELECT accounting_day, plan_channel, sum(amount) AS fact_revenue
    FROM dwh.fact_sales_wide FINAL
    GROUP BY accounting_day, plan_channel
) AS f
    ON p.accounting_day = f.accounting_day AND p.plan_channel = f.plan_channel;

CREATE OR REPLACE VIEW marts.mart_plan_fact_monthly AS
SELECT
    pl.year_month                                                AS year_month,
    pl.plan_channel                                              AS plan_channel,
    pl.plan_revenue                                              AS plan_revenue,
    ifNull(fc.fact_revenue, toDecimal64(0, 2))                   AS fact_revenue,
    ifNull(fc.fact_revenue, toDecimal64(0, 2)) - pl.plan_revenue AS abs_diff,
    round(100.0 * ifNull(fc.fact_revenue, toDecimal64(0, 2)) / nullIf(pl.plan_revenue, 0), 1) AS pct_completion
FROM
(
    SELECT toYYYYMM(accounting_day) AS year_month, plan_channel, sum(plan_revenue) AS plan_revenue
    FROM dwh.fact_plan_daily
    GROUP BY year_month, plan_channel
) AS pl
LEFT JOIN
(
    SELECT toYYYYMM(accounting_day) AS year_month, plan_channel, sum(amount) AS fact_revenue
    FROM dwh.fact_sales_wide FINAL
    GROUP BY year_month, plan_channel
) AS fc
    ON pl.year_month = fc.year_month AND pl.plan_channel = fc.plan_channel;

-- Выручка по годам и рост к предыдущему году
CREATE OR REPLACE VIEW marts.mart_revenue_yoy AS
SELECT
    plan_channel,
    year,
    revenue,
    round(100.0 * revenue / nullIf(prev_revenue, 0) - 100.0, 1) AS yoy_growth_pct
FROM
(
    SELECT
        plan_channel,
        year,
        revenue,
        lagInFrame(revenue) OVER (PARTITION BY plan_channel ORDER BY year
            ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev_revenue
    FROM
    (
        SELECT plan_channel, year, sum(amount) AS revenue
        FROM dwh.fact_sales_wide FINAL
        GROUP BY plan_channel, year
    )
)
ORDER BY plan_channel, year;
