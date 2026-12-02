-- AC-12 reference dashboard queries. Run on the team SQL warehouse after the backfill and record
-- the durations (target: <= 10 s each). Replace amazon_sales with the deployed catalog if different.

-- 1. Daily revenue and units by marketplace, last 12 months
SELECT sales_date, marketplace_id, currency_code,
       sum(gross_item_sales) AS gross_item_sales,
       sum(net_item_sales) AS net_item_sales,
       sum(units) AS units
FROM amazon_sales.reporting.daily_sales
WHERE sales_date >= add_months(current_date(), -12)
GROUP BY ALL
ORDER BY sales_date, marketplace_id;

-- 2. Daily revenue and units by SKU, last 12 months
SELECT sales_date, marketplace_id, seller_sku, any_value(product_title) AS product_title, currency_code,
       sum(gross_item_sales) AS gross_item_sales,
       sum(net_item_sales) AS net_item_sales,
       sum(units) AS units
FROM amazon_sales.reporting.daily_sales
WHERE sales_date >= add_months(current_date(), -12)
GROUP BY sales_date, marketplace_id, seller_sku, currency_code
ORDER BY sales_date, marketplace_id, seller_sku;
