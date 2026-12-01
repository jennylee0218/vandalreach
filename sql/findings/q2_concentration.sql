-- Q2. How concentrated is exposure? Incidents ranked by exposure; cumulative share of all exposure.
-- Window: running sum over the ranking. Downsampled to ~200 points for plotting, plus the 1% / 10% marks.
WITH r AS (
  SELECT row_number() OVER (ORDER BY exposure_views DESC) AS k,
         count(*) OVER () AS n,
         sum(exposure_views) OVER (ORDER BY exposure_views DESC ROWS UNBOUNDED PRECEDING)
           / sum(exposure_views) OVER () AS cum_share
  FROM fact_incident)
SELECT round(100.0 * k / n, 3) AS pct_of_incidents, round(100 * cum_share, 2) AS pct_of_exposure
FROM r
WHERE k % greatest(1, n // 200) = 0 OR k = n OR k = greatest(1, n // 100) OR k = greatest(1, n // 10)
ORDER BY k;
