-- Q5. Day by day: views, edits, incidents and exposure.
SELECT date, views_total, edits, edits_reverted, round(100.0 * edits_reverted / edits, 2) AS pct_edits_reverted,
       incidents, round(exposure_views) AS exposure_views, median_revert_s
FROM fact_daily ORDER BY date;
