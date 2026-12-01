-- Q3. Are busy pages fixed faster? Incidents by the page's traffic decile (10 = most-read tenth).
SELECT p.traffic_decile,
       count(*) AS incidents,
       round(quantile_cont(i.duration_s, 0.25) / 60, 1) AS p25_minutes,
       round(median(i.duration_s) / 60, 1) AS median_minutes,
       round(quantile_cont(i.duration_s, 0.75) / 60, 1) AS p75_minutes,
       round(sum(i.exposure_views)) AS exposure_views,
       round(100 * sum(i.exposure_views) / sum(sum(i.exposure_views)) OVER (), 1) AS pct_of_exposure
FROM fact_incident i JOIN dim_page p USING (page)
GROUP BY 1 ORDER BY 1;
