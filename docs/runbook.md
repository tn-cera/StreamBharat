# Operator runbook

Use docker compose exec workspace bash to run Python commands below. Run Docker commands on the host.

## Start and stop

Start with docker compose up -d and python -m sbetl.smoke after generating the files. Check docker compose ps and docker compose logs --tail 100 kafka-init workspace. Stop with docker compose stop, resume with docker compose start. The supplied broker has ephemeral storage. Removing its container loses the offsets. Keep Kafka and lake checkpoints together. Back up the lake and PostgreSQL before resetting. The make reset target destroys the Kafka and lake history. Use it only in an expendable lab.

## Recovery

1. Stop new replays. Inspect gold.lag, gold.stream_metrics and gold.freshness. Wait until inputs are idle before comparing offsets. A stale table can reflect an upstream stall or a failed warehouse commit.
2. For an ordinary restart, reuse the same checkpoints and run python -m sbetl.pipeline. Trigger an alert investigation if a source remains behind after two processing cycles. The nightly SLA callback logs in Airflow. No external notifications are configured.
3. For a corrupted checkpoint, stop its writer, retain the original checkpoint and Delta history, and rebuild the affected query into a separate clean lake with retained Kafka records or original files. Compare topic, partition and offset coverage before switching. Resetting only a checkpoint against an append sink risks duplicates.
4. For one day run python producers/replay.py --from 2026-10-15 --to 2026-10-15 --speed 0 followed by python -m sbetl.pipeline. For late uploads recompute all affected viewing dates and months, including MAU. Rerun publication after checks.
5. For bad rows inspect bronze.dlq and silver.quarantine_player or silver.quarantine_billing. Fix upstream and resend. Keep the failed payload as evidence. Check the severity in conf/rules.yaml. A FAIL result, unprocessed Kafka offsets or an orphan settlement stops publication. WARN rows remain available to analysts.
6. Pause writers before python -m sbetl.jobs.maintenance. Record its before and after file counts. Preserve version history for investigation.

## Live operations

Run python -m sbetl.jobs.bronze_ingest --continuous for ongoing source ingestion. Use python -m sbetl.jobs.realtime --continuous to follow the bronze changes with affected-group sessions and current subscription state. Initialize the clock table first. Use python -m sbetl.jobs.ad_matching --continuous for a watermarked outer join. Unmatched rows wait for both watermarks. At the end of a finite feed the nightly batch is authoritative. Stop overlapping writers before scheduled batch processing. The preview tables and canonical batch tables are separate. Preview history starts with Kafka.

Trending ranks five-minute windows every 30 seconds with 13 minutes of allowed lateness. The alert topic uses campaign, user, date and reason as a stable key. Daily pacing assumes uniform spending throughout the campaign and a budget divided by inclusive campaign days. Review the live simulator clock before interpreting budgets outside campaign dates. Downstream consumers should deduplicate across a failed publish and retry.

## Deployment boundary

The example passwords, passwordless Jupyter and Docker proxy are for a trusted local lab. Published ports bind to loopback. In production use a secrets manager, service identities, encrypted transport, schema compatibility checks, monitored backups, at least three brokers with replication, a durable outbox for Kafka side effects and isolated Airflow workers.
