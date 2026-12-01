-- Q7. How long did reverted versions stay up, and which of them hold the exposure?
-- "Within 48 h" is the patrol window the risk model is trained on. Reverts after days or weeks are often
-- content disputes rather than vandalism; they are kept in the totals but reported separately here.
-- still_up_at_end = the incident was not reverted by the end of the data (exposure counted to Oct 31).
SELECT CASE WHEN duration_s <= 300 THEN '1. within 5 min'
            WHEN duration_s <= 3600 THEN '2. 5 min to 1 h'
            WHEN duration_s <= 86400 THEN '3. 1 h to 1 day'
            WHEN duration_s <= 172800 THEN '4. 1 to 2 days'
            WHEN duration_s <= 604800 THEN '5. 2 to 7 days'
            ELSE '6. over 7 days' END AS time_up,
       count(*) AS incidents,
       round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct_incidents,
       round(sum(exposure_views)) AS exposure_views,
       round(100 * sum(exposure_views) / sum(sum(exposure_views)) OVER (), 1) AS pct_exposure,
       count(*) FILTER (WHERE editor_type = 'registered') AS by_registered,
       count(*) FILTER (WHERE truncated) AS still_up_at_end
FROM fact_incident
GROUP BY 1
ORDER BY 1;
