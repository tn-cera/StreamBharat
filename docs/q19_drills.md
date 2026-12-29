# Recovery evidence

On a local Kafka 3.8 broker, the first ingestion finished, its Spark process stopped and a second run consumed six new subscription records. All 22 partition checkpoints reached the broker end offsets. Replaying all seven sources for October 15 then added 13,600 deliveries, including 1,746 schema-v2 player deliveries. Delta MERGE recorded 1,612,215 matched rows and zero new IDs.

| Measure over all source dates | Before | After |
|---|---:|---:|
| Distinct player events | 1,612,215 | 1,612,215 |
| Watched seconds | 348,237,045 | 348,237,045 |
| Impressions | 41,981 | 41,981 |
| Settled INR counted once | 3,538,409 | 3,538,409 |

A producer retry can be deduplicated by Kafka idempotence. A day replay has new offsets. Spark checkpoint commits prevent ordinary reprocessing of committed batches. Business IDs, deterministic snapshots and warehouse transactions protect aggregate results. The DLQ and alert publish steps use deterministic keys, but a crash before the Delta acknowledgement can repeat a Kafka message. There is no cross-system exactly-once transaction.

## Reproduce the replay

Run in the workspace container after the bootstrap.

```bash
python -m sbetl.jobs.audit
python producers/replay.py --from 2026-10-15 --to 2026-10-15 --speed 0
python -m sbetl.pipeline
python -m sbetl.jobs.audit
```

## Additional drills to execute on disposable infrastructure

Start a paced replay in a separate producer container with docker compose run --rm workspace python producers/replay.py --speed 1440. Start continuous bronze in the workspace. On the host use docker compose kill workspace and docker compose up -d workspace. Resume with the original checkpoints and compare the audit to a clean baseline after replay finishes.

For the broker outage, stop Kafka with docker compose stop kafka, wait 120 seconds and use docker compose start kafka. Check producer errors and replay any failed time range. Drain the streams and compare all four measures again. Neither abrupt outage was executed on the local stack.
