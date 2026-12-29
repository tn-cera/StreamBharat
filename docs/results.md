# Findings from the seeded replay

All dates below use India time. The offline dashboard restricts reporting to July–October 2026 and uses the charge date for cash attribution. Spark keeps late and out-of-range rows in the lake. The data represents a simulation.

## Audience

The 126 player files contain 1,621,902 records. Removing 9,687 repeat deliveries leaves 1,612,215 event IDs. A median online device gap above ten minutes flags 110 devices using this method. Multi-day transport delays are excluded from the correction band. Offline play retains the reported client clock, even when that clock falls outside the reporting period. A session ends after 30 minutes without events. Heartbeat and completion progress can add up to 300 seconds each. A seek adds zero and repeated frames at the duration add zero. Watch time belongs to the session start date.

| Month | Published mean DAU | Recomputed | Change |
|---|---:|---:|---:|
| July | 698.3 | 703.2 | +0.70% |
| August | 755.2 | 759.4 | +0.56% |
| September | 801.6 | 816.8 | +1.90% |

The published reports used uncorrected client dates and a third-of-month arrival cutoff. Later offline uploads and clock corrections affect each month. In September, 7,323 distinct events had October arrival dates, including a cluster from September 12 uploaded October 5. Restate September and show the original figure alongside it. Monthly activity counts distinct accounts with a heartbeat or completion across the month.

The cricket final generated 31,966 of 45,695 events on September 27. Grouping first by profile, device and content distributes the initial session work. A title-only shuffle would concentrate 70% of event rows in one key. For Dharavi Nights, episode starts fell from 239 profiles on episode 3 to 70 on episode 4. This is a count comparison, not a matched cohort.

## Commercial controls

Across the full input there were 49,953 breaks, 41,981 impressions and 7,972 unfilled opportunities. The four-month dashboard excludes six breaks outside that calendar range. CMP007 exceeded the daily cap by 494 impressions. The matching job uses a 35-minute upper bound, with 40-minute watermarks in the streaming version.

The state machine counted 950 voluntary and 271 involuntary cancellations. Six cancellation events occurred November 6–7. Subscription state uses the newest event timestamp and the supplied explicit cancels. An unclosed failure remains in grace pending an event. The year-spanning replay contains 16,553 unique charges. Within five days of a charge, 16,241 matched once and 50 matched multiple times. Another 262 lacked a match. Identical settlement payloads have no unique gateway ID, so distinct payments with identical fields cannot be separated from replay duplicates. Late-period charges may still be pending. Count one settlement per matched charge for allocation.

Royalties use the partner effective on the viewing day and the larger of earned share and the contractual minimum. PT08 has zero share and zero minimum. Q4 contains only the observed period. Its full contractual minimum is illustrative. Hold payout approval until quarter close. Ten events for a known title predate its available catalog period. Their viewing has no assigned partner. Resolve that discrepancy before finalizing payment.

## Quality and operations

The quality check found 176 restricted starts on kids profiles, all on app 7.1.0. The rule uses the effective catalog and unique starts. Check profile restrictions on that build. There were 682 malformed CDN lines and 11,259 post-expiry heartbeat rows. Quarantine stores offending rows and rule names. Source-quality exceptions are tracked separately from parsing failures.

The local trial used a Kafka 3.8 KRaft broker, PySpark 3.5.3 local[4], Delta 3.2.1 and a temporary PostgreSQL server. Spark used a 3 GB driver, 12 shuffle partitions, two Delta snapshot partitions and a 100,000-offset trigger limit. The largest source needed five batches in the initial catch-up. Its peak measured rate was about 59,030 rows per second. The live trial wrote 2,102 ranked window rows and 15 frequency alerts. The run did not establish sustained throughput, detect two independently timed surges or prove a pacing overspend. Avoid treating peak throughput as capacity.

Eight pytest cases passed. The browser test exercised the six views, month selection and CSV exports at desktop width, then tested navigation and page width on a 390 px viewport. Compose, Airflow and Metabase were not available in this environment. Validate those profiles before claiming a deployed system.
