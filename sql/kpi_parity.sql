-- BeanStream P04 parity KPIs (Task 6). BigQuery Standard SQL.
-- Returns ONE row with six columns, in this exact order:
--   revenue, orders, units, aov, cancellation_rate, customers_with_orders
-- No project id is referenced: the query runs under the CLI's default
-- project (bq --project_id), so tables are referenced as
-- beanstream_marts.<table>.
-- Scope (docs/data-dictionary.md, "Rules and KPI formulas"):
--   revenue / orders / units / aov / customers_with_orders use the KPI
--   filter order_status <> 'cancelled' (cancelled lines stay in the fact
--   and are filtered here, never deleted).
--   cancellation_rate deliberately uses ALL rows: cancelled distinct
--   orders / all distinct orders, as a fraction rounded to 4 dp.
-- Money is NUMERIC; SAFE_DIVIDE guards the two divisions; ROUND fixes
-- the scale (2 dp for revenue/aov, 4 dp for cancellation_rate).
SELECT
  ROUND(SUM(IF(order_status <> 'cancelled', line_amount, 0)), 2) AS revenue,
  COUNT(DISTINCT IF(order_status <> 'cancelled', order_id, NULL)) AS orders,
  SUM(IF(order_status <> 'cancelled', quantity, 0)) AS units,
  ROUND(
    SAFE_DIVIDE(
      SUM(IF(order_status <> 'cancelled', line_amount, 0)),
      COUNT(DISTINCT IF(order_status <> 'cancelled', order_id, NULL))
    ),
    2
  ) AS aov,
  ROUND(
    SAFE_DIVIDE(
      COUNT(DISTINCT IF(order_status = 'cancelled', order_id, NULL)),
      COUNT(DISTINCT order_id)
    ),
    4
  ) AS cancellation_rate,
  COUNT(DISTINCT IF(order_status <> 'cancelled', customer_id, NULL)) AS customers_with_orders
FROM beanstream_marts.fct_sales