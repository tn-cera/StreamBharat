# StreamBharat

An OTT analytics lab using Kafka 3.8, Spark 3.5.3, Delta Lake 3.2.1, PostgreSQL 16 and a portable dashboard. The data is synthetic. Open **dashboard/StreamBharat.html** in a browser for the embedded July–October 2026 warehouse snapshot. It works offline, with six views, month and language filters, chart tooltips and CSV exports.

![StreamBharat audience analytics](docs/dashboard.png)

## Run the project

Install Docker Desktop with Compose v2. Allocate at least 8 GB for core services and preferably 12–16 GB with both optional profiles. Run these commands from this directory.

```bash
docker compose build
docker compose up -d
docker compose exec workspace bash run.sh
docker compose exec workspace python -m pytest -q
docker compose exec workspace python -m sbetl.jobs.audit
```

The first run downloads images and dependencies, generates the seeded raw files, checks connectivity, replays data at maximum speed, runs the pipeline and rewrites the HTML snapshot. Allow time for Spark. On subsequent runs with populated topics, use **docker compose exec workspace python -m sbetl.pipeline** to process pending data. Running run.sh again deliberately replays records.

| Stage | Entry points and decisions |
|---|---|
| Ingest | producers/replay.py emits keyed messages. bronze_ingest checkpoints seven Delta streams. clean stores valid rows and publishes reason-coded failures to ott.dlq. |
| History | batch_master loads references, nested catalogs and both CDN formats. backfill_player reads files through 30 September by server date. Kafka begins on 1 October and includes November spillover. |
| Business logic | silver_player corrects online clocks and merges IDs. sessions measures playback progress. subscription_state builds ordered history. ad_matching reconciles impressions. |
| Analytics | quality executes YAML rules. gold_watch_time computes exact activity and rollups. gold_revenue reconciles charges and calculates partner payouts. |
| Serve | monitoring measures committed progress. check blocks failed controls. serve_postgres stages 15 core tables plus available live results, upserts them atomically and refreshes two views. dashboard/export.py generates a standalone HTML report. |

## Optional live demonstration

After initializing the core stack, run each command in its own terminal. A laptop with limited memory should run one consumer at a time. Omit --continuous for an available-now run of trending or pacing.

```bash
docker compose exec workspace python producers/live.py --stream both --seconds 600
docker compose exec workspace python -m sbetl.jobs.trending --continuous
docker compose exec workspace python -m sbetl.jobs.ad_pacing --continuous
```

Inspect ott.metrics.trending and ott.alerts.ad_pacing in Kafka UI at http://localhost:8080. The portable dashboard is a snapshot. Re-run the serving job after monitoring to update it. See [runbook](docs/runbook.md) for the other streams and failure recovery.

## Orchestration and BI

Set PROJECT_DIR in .env to this checkout's absolute host path, following .env.example. On Windows use forward slashes. Run the full historical bootstrap before scheduling single-day updates.

```bash
docker compose --profile airflow --profile bi up -d
```

Open Airflow at http://localhost:8088. Run sb_stack_check, then streambharat_nightly. Supply {"date":"2026-10-15"} for a historical run. Use {"date":"2026-10-15","fail":1} to exercise the gate in the lab. Shared dimensions, state snapshots, affected quarters and the warehouse refresh are recomputed across dates. The daily table writes use replaceWhere. The schedule is 02:00 IST.

Open Metabase at http://localhost:3000, complete first-time setup and skip adding a database. On the host run **python dashboard/metabase.py**. It prompts for the local Metabase account and provisions six questions against the Docker network database. Both optional profiles need runtime validation in Docker.

## Evidence and scope

Open [the ten-minute walkthrough](docs/demo.html). Read [measured results](docs/results.md), [replay drills](docs/q19_drills.md), [Kafka inspection](docs/q01_kafka_tour.md) and [producer review](docs/q02_producer_review.md). The workbook is in docs. The static dashboard contains aggregates only. Never commit .env, raw files, instructor notes or the lake. Use a private repository. With GitHub CLI and Git installed, run **bash scripts/publish.sh** once from the extracted project directory to create a new private repository under the signed-in personal account.
On Windows, run **.\publish.ps1** in PowerShell with Git and GitHub CLI installed.
