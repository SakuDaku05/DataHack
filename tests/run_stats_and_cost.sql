-- Operations queries for the Lakeflow pipeline.
-- Run these against the TEST workspace/target only. Replace <PIPELINE_ID> with
-- the pipeline ID for interest-rate-pricing-test from the test bundle.
-- The event-log query reports update duration/status. The billing query reports
-- DBUs and estimated public list-price cost (not final billed cost).

-- 1) Run status and duration from the pipeline event log.
WITH event_log_raw AS (
  SELECT *
  FROM event_log('<PIPELINE_ID>')
),
latest_state_per_update AS (
  SELECT
    origin.pipeline_id AS pipeline_id,
    origin.pipeline_name AS pipeline_name,
    origin.update_id AS update_id,
    FROM_JSON(
      details,
      'struct<update_progress: struct<state: string>>'
    ).update_progress.state AS update_state,
    timestamp,
    ROW_NUMBER() OVER (
      PARTITION BY origin.update_id
      ORDER BY timestamp DESC
    ) AS row_num
  FROM event_log_raw
  WHERE event_type = 'update_progress'
),
update_times AS (
  SELECT
    origin.pipeline_id AS pipeline_id,
    origin.pipeline_name AS pipeline_name,
    origin.update_id AS update_id,
    MIN(CASE WHEN event_type = 'create_update' THEN timestamp END) AS start_time,
    MAX(
      CASE
        WHEN event_type = 'update_progress'
         AND FROM_JSON(
           details,
           'struct<update_progress: struct<state: string>>'
         ).update_progress.state IN ('COMPLETED', 'FAILED', 'CANCELED')
        THEN timestamp
      END
    ) AS end_time
  FROM event_log_raw
  WHERE event_type IN ('create_update', 'update_progress')
    AND origin.update_id IS NOT NULL
  GROUP BY origin.pipeline_id, origin.pipeline_name, origin.update_id
  HAVING MIN(CASE WHEN event_type = 'create_update' THEN timestamp END) IS NOT NULL
)
SELECT
  t.pipeline_id,
  t.pipeline_name,
  t.update_id,
  t.start_time,
  COALESCE(t.end_time, CURRENT_TIMESTAMP()) AS end_time,
  ROUND(
    TIMESTAMPDIFF(
      MILLISECOND,
      t.start_time,
      COALESCE(t.end_time, CURRENT_TIMESTAMP())
    ) / 1000.0,
    2
  ) AS duration_seconds,
  COALESCE(s.update_state, 'UNKNOWN') AS update_status
FROM update_times AS t
LEFT JOIN latest_state_per_update AS s
  ON t.update_id = s.update_id
 AND s.row_num = 1
ORDER BY t.start_time DESC;

-- 2) Pipeline DBU usage and estimated list-price cost by update and SKU.
-- Billing records are delayed; recent updates may not appear immediately.
WITH pipeline_usage AS (
  SELECT
    usage_date,
    usage_start_time,
    usage_end_time,
    usage_metadata.dlt_pipeline_id AS pipeline_id,
    usage_metadata.dlt_update_id AS update_id,
    billing_origin_product,
    sku_name,
    usage_unit,
    usage_quantity
  FROM system.billing.usage
  WHERE usage_metadata.dlt_pipeline_id = '<PIPELINE_ID>'
)
SELECT
  u.usage_date,
  u.pipeline_id,
  u.update_id,
  u.billing_origin_product,
  u.sku_name,
  u.usage_unit,
  SUM(u.usage_quantity) AS dbus,
  SUM(
    u.usage_quantity * p.pricing.effective_list.default
  ) AS estimated_list_price_cost
FROM pipeline_usage AS u
LEFT JOIN system.billing.list_prices AS p
  ON u.sku_name = p.sku_name
 AND u.usage_end_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
GROUP BY
  u.usage_date,
  u.pipeline_id,
  u.update_id,
  u.billing_origin_product,
  u.sku_name,
  u.usage_unit
ORDER BY u.usage_date DESC, u.update_id, u.sku_name;
