-- Q6 ("ask it twice", SQL side). Incidents and exposure by who made the first bad edit.
-- The MQL side runs the same question on Atlas (src/wikiwatch/ask_twice.py); the two must agree.
SELECT editor_type, count(*) AS incidents, round(sum(exposure_views), 2) AS exposure_views
FROM fact_incident GROUP BY 1 ORDER BY 1;
