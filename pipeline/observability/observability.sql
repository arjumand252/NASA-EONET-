-- Observability datasets for the NASA-EONET medallion pipeline.
--
-- Source of truth: this pipeline's published event log table, which the
-- pipeline runtime maintains as a regular Delta table in the target schema
-- (nasa_eonet.events_sdp.event_log_affa5ddb_3d6b_445b_a431_343f2a94d82b).
-- Every pipeline update appends events to it, so these views stay current.
-- Note: metrics for update N are fully captured once update N+1 has run.

-- =====================================================================
-- Run logs audit table: one row per pipeline update (run), with timing,
-- trigger cause and final state.
-- =====================================================================
CREATE OR REFRESH MATERIALIZED VIEW pipeline_run_log
COMMENT 'Run log audit: one row per pipeline update with start/end times, duration, cause and final state.'
AS
WITH runs AS (
  SELECT
    origin.update_id AS update_id,
    min(timestamp) AS started_at,
    max(timestamp) AS finished_at,
    max(details:create_update.cause) AS cause
  FROM nasa_eonet.events_sdp.event_log_affa5ddb_3d6b_445b_a431_343f2a94d82b
  WHERE origin.update_id IS NOT NULL
  GROUP BY origin.update_id
),
last_progress AS (
  SELECT update_id, state AS final_state
  FROM (
    SELECT
      origin.update_id AS update_id,
      details:update_progress.state AS state,
      row_number() OVER (PARTITION BY origin.update_id ORDER BY timestamp DESC) AS rn
    FROM nasa_eonet.events_sdp.event_log_affa5ddb_3d6b_445b_a431_343f2a94d82b
    WHERE event_type = 'update_progress'
      AND details:update_progress.state IS NOT NULL
  )
  WHERE rn = 1
)
SELECT
  r.update_id,
  r.started_at,
  r.finished_at,
  cast(unix_seconds(r.finished_at) - unix_seconds(r.started_at) AS int) AS duration_seconds,
  r.cause,
  p.final_state
FROM runs r
LEFT JOIN last_progress p ON r.update_id = p.update_id;

-- =====================================================================
-- Data quality metrics: per update, dataset and expectation, how many
-- records passed and failed.
--   * bronze  -> warn-level `expect` violations (rows are NOT dropped)
--   * silver  -> valid_category / valid_source failed_records are the rows
--                DROPPED by expect_or_drop; geometry_parsed /
--                country_matched failed_records are warn-level failures
--   * gold    -> fact_events expectations
-- =====================================================================
CREATE OR REFRESH MATERIALIZED VIEW data_quality_metrics
COMMENT 'Per-update expectation results per layer/dataset: passed vs failed records. Silver expect_or_drop failures = dropped rows.'
AS
SELECT
  origin.update_id AS update_id,
  element_at(split(exp.dataset, '\\.'), -1) AS dataset_name,
  CASE
    WHEN exp.dataset LIKE '%.bronze_%' THEN 'bronze'
    WHEN element_at(split(exp.dataset, '\\.'), -1) IN
      ('categories', 'sources', 'events', 'events_geo') THEN 'silver'
    ELSE 'gold'
  END AS layer,
  exp.name AS expectation,
  sum(exp.passed_records) AS passed_records,
  sum(exp.failed_records) AS failed_records
FROM nasa_eonet.events_sdp.event_log_affa5ddb_3d6b_445b_a431_343f2a94d82b e
LATERAL VIEW OUTER explode(
  from_json(
    e.details:flow_progress.data_quality.expectations,
    'array<struct<name:string,dataset:string,passed_records:long,failed_records:long>>'
  )
) t AS exp
WHERE e.event_type = 'flow_progress'
  AND exp.dataset IS NOT NULL
GROUP BY ALL;

-- =====================================================================
-- Which rows were dropped (expect_or_drop) or failed warn-level
-- expectations in silver, re-evaluated against the latest state.
-- Identifies the exact categories/sources/events, not just counts.
-- =====================================================================
CREATE OR REFRESH MATERIALIZED VIEW silver_dropped_records
COMMENT 'Exact rows dropped by silver expect_or_drop (categories/sources) and events failing silver expectations, re-evaluated on latest state.'
AS
SELECT
  'category' AS entity,
  cast(id AS string) AS id,
  title,
  'dropped by expect_or_drop valid_category (id or title null)' AS reason
FROM bronze_categories
WHERE id IS NULL OR title IS NULL
UNION ALL
SELECT
  'source',
  cast(id AS string),
  title,
  'dropped by expect_or_drop valid_source (id or title null)'
FROM bronze_sources
WHERE id IS NULL OR title IS NULL
UNION ALL
SELECT
  'event',
  id,
  title,
  'failed expectation geometry_parsed (no parseable geometries)'
FROM events
WHERE size(geometry) <= 0
UNION ALL
SELECT
  'event',
  id,
  title,
  'failed expectation country_matched (no country for centroid: open-ocean or bad coordinates)'
FROM events_geo
WHERE `ISO3166-1-Alpha-3` IS NULL;
