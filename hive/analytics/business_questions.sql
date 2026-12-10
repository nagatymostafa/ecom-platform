SET hive.execution.engine=tez;
SET tez.am.resource.memory.mb=512;
SET hive.tez.container.size=512;
SET tez.am.java.opts=-Xmx384m;
SET hive.tez.java.opts=-Xmx384m;

-- Q1: Daily revenue growth vs previous day (CTE + LAG Window Function)
WITH daily_rev AS (
    SELECT order_date, ROUND(SUM(line_amount), 2) AS revenue_brl
    FROM ecom_gold.fact_sales
    GROUP BY order_date
)
SELECT
    order_date,
    revenue_brl,
    LAG(revenue_brl) OVER (ORDER BY order_date) AS prev_day_revenue,
    ROUND(revenue_brl - COALESCE(LAG(revenue_brl) OVER (ORDER BY order_date), 0), 2) AS daily_delta_brl
FROM daily_rev
ORDER BY order_date;

-- Q2: Cumulative running revenue over business dates (Running SUM Window Function)
WITH daily_rev AS (
    SELECT order_date, ROUND(SUM(line_amount), 2) AS revenue_brl
    FROM ecom_gold.fact_sales
    GROUP BY order_date
)
SELECT
    order_date,
    revenue_brl,
    ROUND(SUM(revenue_brl) OVER (ORDER BY order_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS running_total_brl
FROM daily_rev
ORDER BY order_date;

-- Q3: Top 3 products per category by revenue (JOIN + CTE + RANK Window Function)
WITH prod_sales AS (
    SELECT
        p.category,
        p.product_name,
        ROUND(SUM(f.line_amount), 2) AS revenue_brl,
        RANK() OVER (PARTITION BY p.category ORDER BY SUM(f.line_amount) DESC) AS rnk
    FROM ecom_gold.fact_sales f
    JOIN ecom_gold.dim_product p ON f.product_id = p.product_id
    GROUP BY p.category, p.product_name
)
SELECT category, product_name, revenue_brl, rnk
FROM prod_sales
WHERE rnk <= 3
ORDER BY category, rnk
LIMIT 15;

-- Q4: Top 10 Brazilian states by revenue and average order value (JOIN)
SELECT
    c.state,
    COUNT(DISTINCT f.order_id) AS total_orders,
    ROUND(SUM(f.line_amount), 2) AS revenue_brl,
    ROUND(SUM(f.line_amount_usd), 2) AS revenue_usd,
    ROUND(SUM(f.line_amount) / COUNT(DISTINCT f.order_id), 2) AS aov_brl
FROM ecom_gold.fact_sales f
JOIN ecom_gold.dim_customer c ON f.customer_id = c.customer_id
GROUP BY c.state
ORDER BY revenue_brl DESC
LIMIT 10;

-- Q5: Order status distribution and share of total revenue (CTE + Window SUM)
WITH status_totals AS (
    SELECT order_status, COUNT(DISTINCT order_id) AS order_cnt, ROUND(SUM(line_amount), 2) AS rev_brl
    FROM ecom_gold.fact_sales
    GROUP BY order_status
)
SELECT
    order_status,
    order_cnt,
    rev_brl,
    ROUND(100.0 * rev_brl / SUM(rev_brl) OVER (), 2) AS pct_revenue_share
FROM status_totals
ORDER BY rev_brl DESC;

-- HIV-5: Partition Pruning Proof on fact_sales
EXPLAIN
SELECT order_id, product_id, line_amount
FROM ecom_gold.fact_sales
WHERE order_date = '2018-07-24';
