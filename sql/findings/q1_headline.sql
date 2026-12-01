-- Q1. How many reader views did reverted edits get? (one row)
WITH d AS (SELECT sum(views_total) AS views_total FROM fact_daily),
     i AS (SELECT count(*) AS incidents, sum(exposure_views) AS exposure_views,
                  median(duration_s) AS median_revert_s,
                  sum(exposure_views) FILTER (WHERE duration_s <= 300) AS exposure_fixed_within_5min
           FROM fact_incident)
SELECT i.incidents, round(i.exposure_views) AS exposure_views, d.views_total,
       round(d.views_total / i.exposure_views) AS one_in_n_views,
       i.median_revert_s, round(100 * i.exposure_fixed_within_5min / i.exposure_views, 1) AS pct_exposure_fixed_within_5min
FROM i, d;
