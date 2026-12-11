-- Q4. If patrollers review only the top x% of edits, what share of reader exposure sits on them?
-- Test-period edits only (the model never saw them). Four orderings of the same edits:
--   time order       how the queue works today; unrelated to exposure, so a stable hash stands in for it
--   model risk       P(reverted) from the Spark ML model
--   risk x traffic   P(reverted) x the page's views 3 h before the edit  (what VandalReach proposes)
--   perfect          sorted by the exposure that actually happened (upper bound, needs hindsight)
-- pct_exposure_48h_captured: the same, counting only incidents fixed within 48 h (the patrol window;
-- slower reverts are often content disputes rather than vandalism). "perfect" is ordered on all exposure.
WITH e AS (SELECT rev_id, exposure_views, p_revert, p_revert * views_lag3h AS risk_x_traffic,
                  CASE WHEN secs_to_revert <= 48 * 3600 THEN exposure_views ELSE 0 END AS x48
           FROM read_parquet(getvariable('lake') || '/gold/edits_scored/*.parquet')),
ranked AS (
  SELECT 'time order (today)' AS strategy, row_number() OVER (ORDER BY hash(rev_id)) AS k, exposure_views, x48 FROM e
  UNION ALL SELECT 'model risk', row_number() OVER (ORDER BY p_revert DESC, rev_id), exposure_views, x48 FROM e
  UNION ALL SELECT 'risk x traffic', row_number() OVER (ORDER BY risk_x_traffic DESC, rev_id), exposure_views, x48 FROM e
  UNION ALL SELECT 'perfect (hindsight)', row_number() OVER (ORDER BY exposure_views DESC, rev_id), exposure_views, x48 FROM e),
c AS (
  SELECT strategy, k, count(*) OVER (PARTITION BY strategy) AS n,
         sum(exposure_views) OVER (PARTITION BY strategy ORDER BY k ROWS UNBOUNDED PRECEDING)
           / sum(exposure_views) OVER (PARTITION BY strategy) AS captured,
         sum(x48) OVER (PARTITION BY strategy ORDER BY k ROWS UNBOUNDED PRECEDING)
           / sum(x48) OVER (PARTITION BY strategy) AS captured48
  FROM ranked)
SELECT strategy, round(100.0 * k / n, 2) AS pct_reviewed, round(100 * captured, 2) AS pct_exposure_captured,
       round(100 * captured48, 2) AS pct_exposure_48h_captured
FROM c
WHERE k % greatest(1, n // 400) = 0 OR k = n OR k = n // 20
ORDER BY strategy, k;
