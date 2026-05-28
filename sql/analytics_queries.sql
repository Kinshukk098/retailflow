-- ═══════════════════════════════════════════════════════════════
-- Query 1: Total Revenue by Store by Day
-- ═══════════════════════════════════════════════════════════════
SELECT store_id, order_date, total_orders, total_revenue,
       avg_order_value, total_units_sold, unique_customers
FROM gold_daily_revenue
ORDER BY order_date DESC, total_revenue DESC;


-- ═══════════════════════════════════════════════════════════════
-- Query 2: Top 10 Products by Revenue
-- ═══════════════════════════════════════════════════════════════
SELECT overall_rank, product_name, category, total_orders,
       ROUND(total_revenue, 2) AS total_revenue,
       total_units_sold, ROUND(avg_unit_price, 2) AS avg_unit_price,
       unique_buyers, rank_in_category
FROM gold_top_products
WHERE overall_rank <= 10
ORDER BY overall_rank;


-- ═══════════════════════════════════════════════════════════════
-- Query 3: Month-over-Month Revenue Growth by Store
-- ═══════════════════════════════════════════════════════════════
SELECT store_id, year_month, monthly_revenue, prev_month_revenue,
       COALESCE(mom_growth_pct, 0) AS mom_growth_pct,
       CASE
           WHEN mom_growth_pct > 10    THEN '🟢 Strong Growth'
           WHEN mom_growth_pct > 0     THEN '🟡 Slight Growth'
           WHEN mom_growth_pct IS NULL THEN '⚪ First Month'
           ELSE                             '🔴 Decline'
       END AS growth_status
FROM gold_store_monthly_growth
ORDER BY store_id, year_month;


-- ═══════════════════════════════════════════════════════════════
-- Query 4: Data Quality Check on Silver Layer
-- ═══════════════════════════════════════════════════════════════
SELECT
    COUNT(*)                                              AS total_rows,
    COUNT(DISTINCT order_id)                              AS unique_orders,
    COUNT(*) - COUNT(DISTINCT order_id)                   AS duplicate_orders,
    SUM(CASE WHEN order_id IS NULL     THEN 1 ELSE 0 END) AS null_order_ids,
    SUM(CASE WHEN total_amount IS NULL THEN 1 ELSE 0 END) AS null_amounts,
    SUM(CASE WHEN total_amount <= 0    THEN 1 ELSE 0 END) AS invalid_amounts,
    MIN(order_timestamp)                                  AS earliest_order,
    MAX(order_timestamp)                                  AS latest_order,
    ROUND(AVG(total_amount), 2)                           AS avg_amount
FROM silver_orders;


-- ═══════════════════════════════════════════════════════════════
-- Query 5: Running Total Revenue Over Time (Window Function)
-- ═══════════════════════════════════════════════════════════════
SELECT
    order_date,
    daily_revenue,
    SUM(daily_revenue) OVER (
        ORDER BY order_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running_total_revenue,
    AVG(daily_revenue) OVER (
        ORDER BY order_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS rolling_7day_avg
FROM (
    SELECT order_date, SUM(total_revenue) AS daily_revenue
    FROM gold_daily_revenue
    GROUP BY order_date
) daily
ORDER BY order_date;