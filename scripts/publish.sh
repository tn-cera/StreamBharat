#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
gh auth status || gh auth login --web
if [ ! -d .git ]; then
 git init -b main
 git add .
 git -c user.name=StreamBharat -c user.email=streambharat@localhost commit -m 'Build StreamBharat streaming analytics platform'
fi
gh repo create StreamBharat --private --source=. --remote=origin --push
