#!/usr/bin/env bash
set -euo pipefail

work=$(mktemp -d)
example="$work/offline-backtest.sh"
result="$work/backtest-result.txt"
trap 'rm -f -- "$example" "$result"; rmdir "$work"' EXIT
awk '/^### Offline backtest in Docker$/{heading=1} heading && /^```bash$/{body=1; next} body && /^```$/{exit} body{print}' "$1" > "$example"
[[ -s "$example" ]]
bash "$example" | tee "$result"
if ! grep -Eq '^Backtest completed: [0-9]+ trades, ' "$result"; then
  echo 'The offline backtest did not produce a durable result.' >&2
  exit 1
fi
