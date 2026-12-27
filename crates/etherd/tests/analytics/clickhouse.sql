-- The demo table behind analytics.dailySales: 30 days x 12 shops x 2 currencies.
-- orders = shop + day of month, revenue = orders * 10.5 (EUR) or * 12 (USD).
CREATE DATABASE IF NOT EXISTS analytics;
CREATE TABLE IF NOT EXISTS analytics.daily_sales
(
    day Date,
    shop_id Int64,
    currency LowCardinality(String),
    orders UInt32,
    revenue Float64
)
ENGINE = MergeTree
ORDER BY (day, shop_id, currency);
INSERT INTO analytics.daily_sales
SELECT
    toDate('2026-01-01') + d AS day,
    s AS shop_id,
    c AS currency,
    s + d + 1 AS orders,
    (s + d + 1) * if(c = 'EUR', 10.5, 12.0) AS revenue
FROM (SELECT number AS d FROM numbers(30)) AS days
CROSS JOIN (SELECT number AS s FROM numbers(12)) AS shops
CROSS JOIN (SELECT arrayJoin(['EUR', 'USD']) AS c) AS currencies;
