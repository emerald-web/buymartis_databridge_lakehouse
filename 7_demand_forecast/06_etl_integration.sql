-- M06 — BuyMartis 2027 demand forecast refresh. Runs ONLY as a SQL task on warehouse c490000b3aa83d10.
-- The next refresh baseline is the latest forecast fingerprint; before the first refresh, fall back to the M01 audit row.
-- Unchanged source => empty MERGE source => ZERO ai_forecast calls. This file has no persistent writes except fact_demand_forecast.
-- Error policy: any source/model/validation failure fails before the atomic MERGE commits. SQL warehouse/job logs retain the full traceback; job-level on_failure email raises the alert. Never mutate a partial forecast.

CREATE OR REPLACE TEMP VIEW forecast_m06_live AS
WITH live AS (
  SELECT
    CAST(MAX(transaction_date) AS TIMESTAMP) AS max_transaction_date,
    COUNT(*) AS sale_row_count,
    CAST(ROUND(SUM(total_revenue), 2) AS DECIMAL(38, 2)) AS sum_revenue,
    CAST(ROUND(SUM(line_profit), 2) AS DECIMAL(38, 2)) AS sum_profit
  FROM databridge_catalog.gold.vw_sales_analytics
  WHERE record_type = 'SALE'
)
SELECT CONCAT_WS('|', max_transaction_date, sale_row_count, sum_revenue, sum_profit) AS source_fingerprint
FROM live;

CREATE OR REPLACE TEMP VIEW forecast_m06_guard AS
WITH baseline AS (
  SELECT COALESCE(
    (SELECT CONCAT_WS('|',
           CAST(SPLIT_PART(source_fingerprint, '|', 1) AS TIMESTAMP),
           SPLIT_PART(source_fingerprint, '|', 2),
           CAST(SPLIT_PART(source_fingerprint, '|', 3) AS DECIMAL(38, 2)),
           CAST(SPLIT_PART(source_fingerprint, '|', 4) AS DECIMAL(38, 2)))
     FROM databridge_catalog.gold.fact_demand_forecast
     ORDER BY generated_at DESC LIMIT 1),
    (SELECT CONCAT_WS('|', max_transaction_date, sale_row_count,
                           CAST(sum_revenue AS DECIMAL(38, 2)),
                           CAST(sum_profit AS DECIMAL(38, 2)))
     FROM databridge_catalog.docs.forecast_source_fingerprint
     ORDER BY checked_at DESC LIMIT 1)
  ) AS baseline_fingerprint
)
SELECT
  l.source_fingerprint,
  b.baseline_fingerprint,
  l.source_fingerprint IS DISTINCT FROM b.baseline_fingerprint AS source_changed
FROM forecast_m06_live l
CROSS JOIN baseline b;

-- Guard result is task evidence: source_changed=FALSE means 0 forecast calls and 0 rows changed.
SELECT * FROM forecast_m06_guard;

WITH cat_rev AS (
  SELECT grain_value, ds, revenue_forecast, revenue_upper, revenue_lower
  FROM AI_FORECAST(
    TABLE(SELECT month_start AS ds, grain_value, revenue
          FROM databridge_catalog.silver.vw_forecast_series_category),
    horizon => '2027-12-31', time_col => 'ds', value_col => 'revenue', group_col => 'grain_value',
    prediction_interval_width => 0.95, parameters => '{"global_floor": "0"}'
  )
),
cat_prof AS (
  SELECT grain_value, ds, profit_forecast, profit_upper, profit_lower
  FROM AI_FORECAST(
    TABLE(SELECT month_start AS ds, grain_value, profit
          FROM databridge_catalog.silver.vw_forecast_series_category),
    horizon => '2027-12-31', time_col => 'ds', value_col => 'profit', group_col => 'grain_value',
    prediction_interval_width => 0.95
  )
),
brn_rev AS (
  SELECT grain_value, ds, revenue_forecast, revenue_upper, revenue_lower
  FROM AI_FORECAST(
    TABLE(SELECT month_start AS ds, grain_value, revenue
          FROM databridge_catalog.silver.vw_forecast_series_branch),
    horizon => '2027-12-31', time_col => 'ds', value_col => 'revenue', group_col => 'grain_value',
    prediction_interval_width => 0.95, parameters => '{"global_floor": "0"}'
  )
),
brn_prof AS (
  SELECT grain_value, ds, profit_forecast, profit_upper, profit_lower
  FROM AI_FORECAST(
    TABLE(SELECT month_start AS ds, grain_value, profit
          FROM databridge_catalog.silver.vw_forecast_series_branch),
    horizon => '2027-12-31', time_col => 'ds', value_col => 'profit', group_col => 'grain_value',
    prediction_interval_width => 0.95
  )
),
unified AS (
  SELECT 'CATEGORY' AS forecast_grain, r.grain_value, r.ds AS month_start,
         r.revenue_forecast, r.revenue_upper, r.revenue_lower,
         p.profit_forecast, p.profit_upper, p.profit_lower,
         p.profit_forecast < 0 AS is_profit_risk
  FROM cat_rev r JOIN cat_prof p ON r.grain_value = p.grain_value AND r.ds = p.ds
  UNION ALL
  SELECT 'BRANCH', r.grain_value, r.ds,
         r.revenue_forecast, r.revenue_upper, r.revenue_lower,
         p.profit_forecast, p.profit_upper, p.profit_lower,
         p.profit_forecast < 0
  FROM brn_rev r JOIN brn_prof p ON r.grain_value = p.grain_value AND r.ds = p.ds
)
MERGE INTO databridge_catalog.gold.fact_demand_forecast AS tgt
USING (
  SELECT u.forecast_grain, u.grain_value, u.month_start,
         u.revenue_forecast, u.revenue_upper, u.revenue_lower,
         u.profit_forecast, u.profit_upper, u.profit_lower,
         u.is_profit_risk, 'ai_forecast_v1' AS model_version,
         current_timestamp() AS generated_at, l.source_fingerprint
  FROM unified u
  CROSS JOIN forecast_m06_live l
  CROSS JOIN forecast_m06_guard g
  WHERE g.source_changed
    AND u.month_start >= TIMESTAMP '2027-01-01'
) AS src
ON  tgt.forecast_grain = src.forecast_grain
AND tgt.grain_value = src.grain_value
AND tgt.month_start = src.month_start
WHEN MATCHED THEN UPDATE SET
  tgt.revenue_forecast = src.revenue_forecast, tgt.revenue_upper = src.revenue_upper,
  tgt.revenue_lower = src.revenue_lower, tgt.profit_forecast = src.profit_forecast,
  tgt.profit_upper = src.profit_upper, tgt.profit_lower = src.profit_lower,
  tgt.is_profit_risk = src.is_profit_risk, tgt.model_version = src.model_version,
  tgt.generated_at = src.generated_at, tgt.source_fingerprint = src.source_fingerprint
WHEN NOT MATCHED THEN INSERT
  (forecast_grain, grain_value, month_start, revenue_forecast, revenue_upper, revenue_lower,
   profit_forecast, profit_upper, profit_lower, is_profit_risk, model_version, generated_at, source_fingerprint)
VALUES
  (src.forecast_grain, src.grain_value, src.month_start, src.revenue_forecast, src.revenue_upper, src.revenue_lower,
   src.profit_forecast, src.profit_upper, src.profit_lower, src.is_profit_risk, src.model_version,
   src.generated_at, src.source_fingerprint);