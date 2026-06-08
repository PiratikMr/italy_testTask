-- Проверки качества. status='FAIL' + severity='error' -> падает задача dq_post

-- Каждый order_type должен быть в справочнике каналов (иначе план-факт неполный)
-- Проверяем сам контракт (наличие в справочнике), а не строку-заглушку из трансформации
SELECT 'unmapped_order_type' AS check_name, 'error' AS severity,
       count() AS unmapped_types,
       if(count() = 0, 'PASS', 'FAIL') AS status
FROM
(
    SELECT DISTINCT order_type
    FROM dwh.fact_sales_wide
    WHERE order_type NOT IN (SELECT order_type FROM dwh.order_type_channel_map)
);

-- Реальная продажа (qty>0, сумма>0) без гостей - не должно быть
SELECT 'sale_without_guests' AS check_name, 'error' AS severity,
       count() AS rows_cnt,
       if(count() = 0, 'PASS', 'FAIL') AS status
FROM dwh.fact_sales_wide
WHERE line_type = 'sale' AND dish_qty > 0 AND amount > 0 AND guest_count = 0;

-- Отрицательные суммы вне округлений
SELECT 'unexpected_negative_amount' AS check_name, 'error' AS severity,
       count() AS rows_cnt,
       if(count() = 0, 'PASS', 'FAIL') AS status
FROM dwh.fact_sales_wide
WHERE amount < 0 AND line_type != 'rounding';

-- Закрытие чека раньше открытия
SELECT 'close_before_open' AS check_name, 'error' AS severity,
       count() AS rows_cnt,
       if(count() = 0, 'PASS', 'FAIL') AS status
FROM dwh.fact_sales_wide
WHERE service_minutes < 0;

-- Аномально долгие чеки (>1 суток открыты) - забытые открытыми/брони
SELECT 'abnormal_long_open_checks' AS check_name, 'warn' AS severity,
       uniqExact(check_number) AS checks_cnt,
       'PASS' AS status
FROM dwh.fact_sales_wide
WHERE service_minutes > 1440;

-- Сверка плана по каналам с объявленным итогом (допуск 1 руб.)
SELECT 'plan_total_reconciliation' AS check_name, 'warn' AS severity,
       sum(plan_revenue) AS sum_by_channel,
       (SELECT sum(toFloat64OrZero(value)) FROM raw.plan WHERE metric = 'plan_total') AS declared_total,
       if(abs(sum(plan_revenue) -
              (SELECT sum(toFloat64OrZero(value)) FROM raw.plan WHERE metric = 'plan_total')) <= 1,
          'PASS', 'FAIL') AS status
FROM dwh.fact_plan_daily;

-- Полнота: число строк ODS = числу строк RAW (ничего не потеряли)
SELECT 'rowcount_raw_vs_ods' AS check_name, 'error' AS severity,
       (SELECT count() FROM raw.fact_sales) AS raw_rows,
       (SELECT count() FROM ods.fact_sales FINAL) AS ods_rows,
       if((SELECT count() FROM raw.fact_sales) = (SELECT count() FROM ods.fact_sales FINAL),
          'PASS', 'FAIL') AS status;

-- Точные дубли строк в источнике (информационно: сохраняем все, но сигналим)
SELECT 'exact_duplicate_lines' AS check_name, 'warn' AS severity,
       sum(cnt - 1) AS dup_rows,
       'PASS' AS status
FROM
(
    SELECT count() AS cnt
    FROM raw.fact_sales
    GROUP BY accounting_day, check_number, open_time, close_time, dish,
             dish_category, order_type, dish_qty, guest_count, amount_with_discount
    HAVING cnt > 1
);

-- Распределение line_type (информационно)
SELECT 'line_type_distribution' AS check_name, 'info' AS severity,
       line_type, count() AS rows_cnt,
       round(100.0 * count() / (SELECT count() FROM dwh.fact_sales_wide), 1) AS pct,
       'PASS' AS status
FROM dwh.fact_sales_wide
GROUP BY line_type
ORDER BY rows_cnt DESC;
