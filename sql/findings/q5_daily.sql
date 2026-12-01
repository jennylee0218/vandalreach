-- Q5. Day by day: views, edits, incidents and exposure (each incident counted on the day it started).
-- exposure_fixed_48h: only incidents reverted within 48 h. The total falls toward the end of October
-- because reverts made after Oct 31 aren't in the October snapshot; the 48 h series is only cut off on
-- the last two days.
WITH f AS (SELECT date, sum(exposure_views) FILTER (WHERE duration_s <= 48 * 3600) AS x48
           FROM fact_incident GROUP BY 1)
SELECT d.date, d.views_total, d.edits, d.edits_reverted, round(100.0 * d.edits_reverted / d.edits, 2) AS pct_edits_reverted,
       d.incidents, round(d.exposure_views) AS exposure_views, round(coalesce(f.x48, 0)) AS exposure_fixed_48h,
       d.median_revert_s
FROM fact_daily d LEFT JOIN f ON f.date = CAST(d.date AS DATE)
ORDER BY d.date;
