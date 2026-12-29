#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
if [ ! -s data/raw/player/playback_2026-11-03.json ] || [ ! -f data/raw/reference/published_metrics.csv ]; then
 python generate_streambharat.py
fi
python -m sbetl.smoke
python producers/replay.py --from 2025-05-01 --to 2026-11-07 --sources subscriptions,settlements,ratings,search,ad_breaks,impressions --speed 0
python producers/replay.py --from 2026-10-01 --to 2026-11-03 --sources player --speed 0
python -m sbetl.pipeline
