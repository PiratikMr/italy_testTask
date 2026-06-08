-- raw -> ods -> dwh. Запускать после sql/ddl.sql и загрузки raw.* из ETL

TRUNCATE TABLE IF EXISTS ods.fact_sales;
INSERT INTO ods.fact_sales
SELECT
    toDate(parseDateTimeBestEffort(accounting_day)),
    toUInt64OrZero(check_number),
    parseDateTimeBestEffort(open_time),
    toUInt8OrZero(open_hour),
    parseDateTime64BestEffortOrZero(close_time, 3),
    toUInt8OrZero(close_hour),
    dish,
    dish_category,
    if(startsWith(dish_category, 'Д.'), substringUTF8(dish_category, 3), dish_category) AS category_base,
    toUInt8(startsWith(dish_category, 'Д.')),
    order_type,
    -- неизвестный order_type помечаем 'UNKNOWN'; полноту контролирует DQ unmapped_order_type
    dictGetOrDefault('dwh.dict_order_type_channel', 'plan_channel', tuple(order_type), 'UNKNOWN') AS plan_channel,
    multiIf(
        startsWith(dish, 'Округление'),              'rounding',
        category_base IN ('МОДИФИКАТОРЫ', 'ДОПЫ'),   'modifier',
        category_base IN ('АКЦИИ/ПОДАРКИ', 'ПРОМО'), 'gift_promo',
        'sale'),
    toInt32OrZero(dish_qty),
    toInt32OrZero(guest_count),
    toDecimal64(round(toFloat64OrZero(amount_with_discount), 2), 2),
    toUInt64(_row_num),
    now()
FROM raw.fact_sales;

TRUNCATE TABLE IF EXISTS dwh.fact_sales_wide;
INSERT INTO dwh.fact_sales_wide
SELECT
    accounting_day,
    toYear(accounting_day),
    toMonth(accounting_day),
    toDayOfMonth(accounting_day),
    toDayOfWeek(accounting_day),
    toUInt8(toDayOfWeek(accounting_day) >= 6),
    check_number,
    open_time,
    open_hour,
    close_time,
    close_hour,
    dateDiff('minute', open_time, toDateTime(close_time)),
    dish,
    dish_category,
    category_base,
    is_delivery_menu,
    order_type,
    plan_channel,
    line_type,
    toUInt8(line_type = 'sale' AND dish_qty > 0),
    dish_qty,
    guest_count,
    amount,
    line_id,
    now()
FROM ods.fact_sales;

TRUNCATE TABLE IF EXISTS dwh.fact_plan_daily;
INSERT INTO dwh.fact_plan_daily
SELECT
    toDate(parseDateTimeBestEffort(accounting_day)),
    channel,
    toDecimal64(round(toFloat64OrZero(value), 2), 2),
    now()
FROM raw.plan
WHERE metric = 'plan_revenue';
