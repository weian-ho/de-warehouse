# Incident: 10,000 trades with negative prices, 2025-01-01

> **This was a planned failure drill.** The staging data was intentionally corrupted on 2026-12-28 to evaluate the pipeline's detection, isolation, recovery and publication mechanisms. The pipeline's observed behaviour was real.

## Summary

A controlled fault injection introduced negative prices into 10,000 BTCUSDT trades in the staging layer. The quality gate detected the invalid records and blocked publication of the affected Gold build, while the independent reader continued to observe the previously published data throughout the drill.

| Attribute | Result |
|---|---|
| Incident date | 2026-12-28 |
| Affected partition | 2025-01-01 UTC |
| Symbol | BTCUSDT |
| Affected staging rows | 10,000 |
| Severity | No observed downstream data impact |
| Detected by | `quarantined_trades` quality check |
| Time to detection | 4 minutes 48 seconds from pipeline run start |
| Detection to recovery | 8 minutes 10 seconds |
| Incident duration | 12 minutes 58 seconds from failed run start to successful publication |
| Status | Resolved |

## Timeline (UTC)

### Phase 1 — Automatic recovery from missing records

| Time | Event |
|---|---|
| 13:09:54 | `ensure_staging` started — attempt 8 |
| 13:10:32 | `ensure_staging` succeeded |
| 13:10:39 | `validate_staging` succeeded |
| 13:10:41 | `apply_dim_snapshots` succeeded |
| 13:12:07 | `build_gold_day` succeeded |
| 13:13:55 | `quality_gate` succeeded |
| 13:14:01 | Publication succeeded |

The pipeline completed the missing-record recovery scenario without a blocking quality failure.

### Phase 2 — Negative-price fault injection

| Time | Event |
|---|---|
| 13:22:29 | `ensure_staging` started — attempt 9 |
| 13:23:25 | `ensure_staging` succeeded |
| 13:23:37 | `validate_staging` succeeded |
| 13:23:39 | `apply_dim_snapshots` succeeded |
| 13:24:51 | `build_gold_day` succeeded |
| 13:27:17 | Quality check detected 10,000 quarantined trades |
| 13:27:18 | Quality gate failed with `PermanentError` |
| [Confirm timestamp] | Failure notification received through Discord |

The candidate Gold build was blocked from publication.

### Phase 3 — Recovery and successful publication

| Time | Event |
|---|---|
| 13:31:33 | `ensure_staging` started — attempt 10 |
| 13:32:30 | `ensure_staging` succeeded |
| 13:32:42 | `validate_staging` succeeded |
| 13:32:44 | `apply_dim_snapshots` succeeded |
| 13:33:44 | `build_gold_day` succeeded |
| 13:35:14 | `quality_gate` succeeded |
| 13:35:27 | Publication succeeded |

The repaired partition was successfully released to consumers.

## Impact

An independent background reader periodically queried `mart.v_fact_trade` throughout the experiment. It recorded the published row count, total quote value and whether all trade prices remained positive.

The following command summarised the reader observations:

```bash
sort /tmp/reader.txt | uniq -c
```

Result:

```text
25 653485|975444194.1379983000000000|t
```

| Observed metric | Result |
|---|---:|
| Completed reader observations | 25 |
| Distinct observed results | 1 |
| Published trade count | 653,485 |
| Total quote value | 975,444,194.1379983 |
| All observed prices positive | True |
| Logged reader errors | 0 |

All 25 completed observations returned identical aggregate results. No sampled observation exposed the corrupted candidate build.

This provides evidence that the write–audit–publish mechanism maintained consumer access to the previously approved data while the affected partition was being repaired. However, periodic polling does not establish continuous availability or complete row-level equality between observations.

## Detection

The incident was detected by the `quarantined_trades` quality check at 13:27:17 UTC.

The recorded check result was:

```text
Observed: 10000 x NON_POSITIVE_PRICE
First affected trade ID: 3358904174
Expected: at most 0
Result: FAIL
```

The earlier pipeline tasks succeeded because the corrupted records retained their original trade IDs, timestamps and row counts. Consequently, the staging completeness checks did not identify missing records.

During the Gold build, the quarantine mechanism excluded the 10,000 invalid trades. Transactional reconciliation still succeeded because every staging record was accounted for in either Gold or quarantine.

The quality gate subsequently detected that the number of quarantined records exceeded its permitted threshold of zero. It raised a permanent error and prevented the publication task from releasing the candidate build.

The previously approved version remained available through the Mart layer.

## Root cause

The immediate cause was a deliberate SQL update that converted the prices of 10,000 staging trades into negative values:

```sql
UPDATE raw.binance_agg_trades
SET price = -abs(price)
WHERE ...;
```

In a production environment, a similar incident could result from an incorrect transformation, an upstream application defect, or an unintended modification of staging data.

The existing ingestion mechanism prevents duplicate trade IDs but does not guarantee that an existing record contains correct business values. Therefore, corrupted records can remain in staging until explicitly detected and repaired.

## Fix

The affected staging records were deleted, and the Airflow DAG was executed again:

```bash
psql_dw -c "DELETE FROM raw.binance_agg_trades
WHERE $BLOCK AND price <= 0"

rebuild
```

Deleting the corrupted records was necessary because the ingestion mechanism uses:

```sql
ON CONFLICT (symbol, agg_trade_id) DO NOTHING
```

Simply replaying the original source file would not overwrite existing corrupted records with matching trade IDs.

After deletion, `ensure_staging` recognised the incomplete partition and reloaded the missing records from the original daily source file.

The subsequent Gold rebuild and quality gate succeeded, and the publication task released the repaired version at 13:35:27 UTC.

## What went well

- Missing staging records were recovered automatically through source replay.
- All 10,000 negative-price records were detected and quarantined.
- The quality gate successfully blocked publication of the invalid candidate build.
- The previous approved version remained available to the independent reader.
- All 25 completed reader observations returned identical aggregate results.
- Persistent pipeline metadata provided a traceable incident and recovery timeline.
- The pipeline successfully recovered through its existing orchestration workflow without requiring a separate manual Gold repair procedure.

## What did not go well

- The initial reader polling interval of five seconds created noticeable resource contention in the local environment. A representative polling query took approximately 22.5 seconds against 653,485 published trades, so the interval was increased to 60 seconds.
- Internally consistent but incorrect positive prices may remain undetected because the current reconciliation checks primarily compare Gold against staging.
- The implementation has a known limitation in which a damaged cached source ZIP may be retried without being replaced.
- Reader samples currently contain aggregate results without individual observation timestamps, limiting the precision of the incident impact timeline.

## Prevention

| Action | Rationale | Status |
|---|---|---|
| Reconcile daily trade value against an independent source, such as Binance's daily candle data | Detect incorrect values that remain internally consistent across staging and Gold | Open |
| Validate cached ZIP files against their expected checksums before reuse | Prevent repeated processing of damaged source files | Open |
| Record timestamps for individual reader observations and alert deliveries | Improve incident timeline precision and evidence of consumer availability | Open |
| Optimise Mart monitoring queries and configure appropriate polling intervals | Reduce monitoring-related resource contention | Open |

## Conclusion

The drill demonstrated that the pipeline can automatically recover from missing source records and prevent a candidate build that fails its quality checks from reaching the consumer-facing Mart.

The combination of idempotent processing, transactional reconstruction, quarantine, quality gates, publication controls and persistent observability enabled recovery while preserving the observed published data.

The remaining priority is strengthening external data validation so that the pipeline can detect incorrect but plausible values, rather than relying solely on internal reconciliation.

## Reproducing the incident timeline

```bash
psql_dw -v d="$D" -v s="$S" -v since="$SINCE" <<'SQL'
SELECT to_char(at AT TIME ZONE 'UTC', 'HH24:MI:SS') AS utc,
       event,
       left(detail, 90) AS detail
FROM (
    SELECT started_at AS at, id,
           task || ' started' AS event,
           'attempt ' || attempt AS detail
    FROM meta.pipeline_runs
    WHERE day = :'d'
      AND symbol = :'s'
      AND task = 'ensure_staging'

    UNION ALL

    SELECT finished_at, id,
           task || ' ' || status,
           coalesce(split_part(error, E'\n', 1), '')
    FROM meta.pipeline_runs
    WHERE day = :'d'
      AND symbol = :'s'
      AND finished_at IS NOT NULL

    UNION ALL

    SELECT checked_at, id,
           'check: ' || check_name || ' ' || status,
           'observed ' || observed ||
           ', expected ' || expected
    FROM meta.check_results
    WHERE day = :'d'
      AND symbol = :'s'
      AND status <> 'PASS'
) e
WHERE at >= :'since'
ORDER BY at, id;
SQL
```