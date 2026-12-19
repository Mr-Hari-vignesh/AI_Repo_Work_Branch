# DE-007 test evidence

Run: 2026-12-19 11:10 IST, command `src/run_sql.ps1 -Files tests/test_evidence.sql` against `hari_vignesh.de007` after drop_01 (baseline) + drop_02 (fault injection).

| Test | Result | Evidence |
|---|---|---|
| T1 retry: re-run COPY INTO | PASS | rows loaded on retry: 0 |
| T2 silver unique run_id | PASS | 2332 rows / 2332 keys |
| T3 bronze = silver + quarantine | PASS | bronze=2389 silver=2332 quarantine=57 |
| T4 redelivered batch quarantined | PASS | 48 rows of the redelivery file in quarantine |
| T5 malformed billing rejected | PASS | 0 invalid dbu rows in silver |
| T6 schema drift detected | PASS | DQ01 new: photon_enabled; DQ02 new: sku_region |
| T7 late arrivals flagged | PASS | 84 late runs loaded with is_late_arrival = true |
| T8 seeded issues detected | PASS | 10/10 detected |
| T9 anomaly model precision/recall | PASS | Robust z (median/MAD, z>3.5, >=1.5x): TP=1 FP=0 FN=0 over 455 workload-days |
| T10 incidents explained | PASS | 9 incidents, 9 AI briefs, 0 fallback |

