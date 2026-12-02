#!/usr/bin/env bash
set -euo pipefail
BASE="${HOME}/.reviewsys"; DATA="${BASE}/observability-data"
mkdir -p "$DATA"
"${BASE}/venv/bin/reviewsys" --config "${BASE}/config.toml" export-status --output "$DATA"
cd "$DATA"
if [ ! -d .git ]; then git init -q; git checkout -q -b observability-data; git remote add origin https://github.com/thepastaclaw/review-system.git; fi
# a lock this old was left by a git that was killed; nothing else writes here
find .git -type f -name '*.lock' -mmin +10 -delete
mkdir -p .github/workflows
cp "${BASE}/src/.github/workflows/pages.yml" .github/workflows/pages.yml
git add status.json
# stages new, changed and aged-out (deleted) day files alike
[ -d days ] && git add --all days
git add .github/workflows/pages.yml
git diff --cached --quiet && exit 0
# gc in the foreground: the unit kills a detached one when this script exits, stranding its ref lock
git -c gc.autoDetach=false -c maintenance.autoDetach=false -c user.name=reviewsys -c user.email=reviewsys@thepastaclaw.ai commit -q -m "chore: publish review status"
git push -q origin observability-data
