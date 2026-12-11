-- VandalReach star schema in DuckDB, built as views over the gold Parquet tables (no copy).
-- Why DuckDB: the analysis is wide scans + joins + windows over a few GB of columnar files on one
-- machine; DuckDB reads Parquet in place, in parallel, with no server to run.
--
--   duckdb data/wikiwatch.duckdb -c ".read sql/star_schema.sql"    (run from the repo root; set LAKE first)
--
-- Grain:
--   fact_incident  one reverted stretch (bad edits undone by one revert)     gold/incidents
--   fact_edit      one human article edit                                   gold/edits
--   fact_page_day  one page x day of views (edited pages only)              gold/page_day
--   dim_page, dim_date, dim_editor_type, dim_reverter_kind

CREATE OR REPLACE VIEW fact_incident AS
SELECT incident_id, title AS page, CAST(start_ts AS DATE) AS date, start_ts, end_ts, duration_s,
       editor_type, reverter_kind, reverter, n_bad_edits, n_editors, bytes_changed,
       exposure_views, hours_spanned, truncated, bad_comment, revert_comment
FROM read_parquet(getvariable('lake') || '/gold/incidents/*.parquet');

CREATE OR REPLACE VIEW fact_edit AS
SELECT * FROM read_parquet(getvariable('lake') || '/gold/edits/*/*.parquet', hive_partitioning = true);

CREATE OR REPLACE VIEW fact_page_day AS
SELECT title AS page, date, views, prev7_avg, spike_ratio
FROM read_parquet(getvariable('lake') || '/gold/page_day/*.parquet');

CREATE OR REPLACE VIEW fact_daily AS
SELECT * FROM read_parquet(getvariable('lake') || '/gold/daily/*.parquet');

-- Pages, ranked by their total views over the window; decile 10 = most-read tenth of edited pages.
CREATE OR REPLACE VIEW dim_page AS
SELECT page, total_views, days_with_views,
       ntile(10) OVER (ORDER BY total_views, page) AS traffic_decile,   -- page breaks ties: same deciles every run
       percent_rank() OVER (ORDER BY total_views) AS traffic_pct_rank
FROM (SELECT page, sum(views) AS total_views, count(*) AS days_with_views FROM fact_page_day GROUP BY page);

CREATE OR REPLACE VIEW dim_date AS
SELECT date, dayname(date) AS weekday, isodow(date) >= 6 AS is_weekend, strftime(date, '%Y-%m') AS month
FROM fact_daily;

CREATE OR REPLACE VIEW dim_editor_type AS
SELECT * FROM (VALUES
  ('temporary',  'Logged-out editor with a temporary account (replaced IP editing in 2025)'),
  ('ip',         'Logged-out editor shown by IP address'),
  ('newcomer',   'Registered account with at most 10 edits so far'),
  ('registered', 'Registered account with more than 10 edits'),
  ('bot',        'Bot account (excluded from incidents)')) t(editor_type, meaning);

CREATE OR REPLACE VIEW dim_reverter_kind AS
SELECT * FROM (VALUES
  ('ClueBot NG', 'machine', 'Anti-vandalism bot; reverts within seconds'),
  ('other bot', 'machine', 'Any other bot account'),
  ('Huggle', 'tool', 'Patrol tool for high-speed review'),
  ('Twinkle', 'tool', 'Gadget for quick reverts and warnings'),
  ('Ultraviolet/RedWarn', 'tool', 'Patrol gadget'),
  ('rollback', 'tool', 'One-click rollback (trusted users)'),
  ('undo', 'manual', 'The Undo link on a diff'),
  ('manual', 'manual', 'Restored an older version by hand'),
  ('unknown', 'unknown', 'Revert happened outside the downloaded months')) t(reverter_kind, family, meaning);
