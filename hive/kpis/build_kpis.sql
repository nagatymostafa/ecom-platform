SET hive.execution.engine=tez;
SET tez.am.resource.memory.mb=512;
SET hive.tez.container.size=512;
SET tez.am.java.opts=-Xmx384m;
SET hive.tez.java.opts=-Xmx384m;

-- Populate bucketed dim_customer via Hive so hash bucketing is properly enforced
INSERT OVERWRITE TABLE ecom_gold.dim_customer
SELECT customer_id, country, city, state
FROM ecom_gold.dim_customer_stg;

-- KPI 1: Daily Sales (orders, revenue, AOV)
INSERT OVERWRITE TABLE ecom_gold.kpi_daily_sales
SELECT
    order_date,
    COUNT(DISTINCT order_id) AS total_orders,
    ROUND(SUM(line_amount), 2) AS total_revenue_brl,
    ROUND(SUM(line_amount_usd), 2) AS total_revenue_usd,
    ROUND(SUM(line_amount) / COUNT(DISTINCT order_id), 2) AS avg_order_value_brl
FROM ecom_gold.fact_sales
GROUP BY order_date;

-- KPI 2: Top Products Ranked Within Category
INSERT OVERWRITE TABLE ecom_gold.kpi_top_products
SELECT
    p.category,
    f.product_id,
    p.product_name,
    ROUND(SUM(f.line_amount), 2) AS total_revenue_brl,
    RANK() OVER (PARTITION BY p.category ORDER BY SUM(f.line_amount) DESC) AS category_rank
FROM ecom_gold.fact_sales f
JOIN ecom_gold.dim_product p ON f.product_id = p.product_id
GROUP BY p.category, f.product_id, p.product_name;

-- KPI 3 (Choice): Revenue & Orders by Customer Geography (State/City)
INSERT OVERWRITE TABLE ecom_gold.kpi_customer_geo
SELECT
    c.state,
    c.city,
    COUNT(DISTINCT f.customer_id) AS unique_customers,
    COUNT(DISTINCT f.order_id) AS total_orders,
    ROUND(SUM(f.line_amount), 2) AS total_revenue_brl
FROM ecom_gold.fact_sales f
JOIN ecom_gold.dim_customer c ON f.customer_id = c.customer_id
GROUP BY c.state, c.city;
