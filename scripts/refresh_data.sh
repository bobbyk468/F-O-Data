#!/usr/bin/env bash
# Core data refresh for ALL timeframes. Each stage runs even if an earlier one failed; the script exits 1
# (and lists the failed stages) if any stage failed. A failed login aborts everything.
#
# Three lanes (independent of each other):
#   5min : 5min indices -> 5min F&O stocks -> 5min stragglers -> NIFTY 50 aggregate volume
#   15min: 15min + EOD -> derived NIFTY 50 timeframes (20/30/35/45/50min, 1hr)
#   1min : 1min
#
# Default: lanes run one after another.   PARALLEL=1: lanes run at the same time (~9 min instead of ~13),
# each lane with PARALLEL_WORKERS (default 3) workers, output lines prefixed [5min] / [15min] / [1min].
# Kite allows ~3 historical requests/s per session; 3 lanes x 3 workers has run clean, do not go much higher.
set -uo pipefail

export TZ=Asia/Kolkata
export PYTHONUNBUFFERED=1

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${ROOT}/.venv/bin/python"
WORKERS="${SCHEDULE_WORKERS:-4}"
PARALLEL="${PARALLEL:-0}"
PARALLEL_WORKERS="${PARALLEL_WORKERS:-3}"
TO_DATE="${TO_DATE:-$(date '+%Y-%m-%d')}"

cd "$ROOT"
if [[ ! -x "$PY" ]]; then
  echo "ERROR: venv python missing: $PY"
  echo "Create with: python3 -m venv .venv && .venv/bin/pip install -r requirements.txt"
  exit 1
fi

FAIL_FILE="$(mktemp -t refresh_failed.XXXXXX)"
trap 'rm -f "$FAIL_FILE"' EXIT
LANE_PREFIX=""

# run_stage "<name>" cmd...  -- streams output, records the stage as failed (in $FAIL_FILE, safe to append from
# several lanes at once) on a non-zero exit or on error markers in its output.
run_stage() {
  local name="$1"; shift
  local log; log="$(mktemp -t refresh_stage.XXXXXX)"
  local t0=$SECONDS
  echo "${LANE_PREFIX}--- ${name} ---"
  echo "${LANE_PREFIX}\$ ${*//"$PY"/python}   [started $(date '+%H:%M:%S')]"
  "$@" 2>&1 | tee "$log" | awk -v p="$LANE_PREFIX" '{ print p $0; fflush() }'
  local rc=${PIPESTATUS[0]}
  echo "${LANE_PREFIX}    finished ${name} in $((SECONDS - t0))s (exit ${rc}) [$(date '+%H:%M:%S')]"
  if [[ $rc -ne 0 ]]; then
    echo "${LANE_PREFIX}!!! STAGE FAILED: ${name} (exit ${rc})"
    echo "$name" >> "$FAIL_FILE"
  elif grep -qE '^FAILED|\[FAILED\]|Error:|Traceback|Full refetch incomplete' "$log"; then
    echo "${LANE_PREFIX}!!! STAGE HAD ERRORS: ${name}"
    echo "$name (errors in output)" >> "$FAIL_FILE"
  fi
  rm -f "$log"
}

lane_5min() {   # $1 = workers
  run_stage "5min indices"              "$PY" -u fetch_all_indices_5min.py --workers "$1" --to-date "$TO_DATE"
  run_stage "5min F&O stocks"           "$PY" -u fetch_fo_stocks_5min.py --workers "$1" --to-date "$TO_DATE"
  run_stage "5min stragglers"           "$PY" -u fetch_code/update_5min_stragglers.py --to-date "$TO_DATE"
  run_stage "NIFTY 50 aggregate volume" "$PY" -u fetch_code/build_nifty50_index_volume.py
}

lane_15min() {  # $1 = workers
  run_stage "15min + EOD"                 "$PY" -u fetch_code/update_incremental.py --only all --workers "$1" --delay 0.05 --to-date "$TO_DATE"
  run_stage "derived NIFTY 50 timeframes" "$PY" -u data/indices/resample_15min_to_30min.py
}

lane_1min() {   # $1 = workers
  run_stage "1min" "$PY" -u fetch_code/update_1min.py --workers "$1" --to-date "$TO_DATE"
}

echo "=== refresh ${TO_DATE} started $(date '+%Y-%m-%d %H:%M:%S %Z') (parallel=${PARALLEL}) ==="

echo "--- session: test_login ---"
if ! "$PY" -u fetch_code/test_login.py; then
  echo "!!! LOGIN FAILED -- aborting (nothing was fetched)"
  exit 2
fi

if [[ "$PARALLEL" == "1" ]]; then
  ( LANE_PREFIX="[5min] ";  lane_5min  "$PARALLEL_WORKERS" ) &
  ( LANE_PREFIX="[15min] "; lane_15min "$PARALLEL_WORKERS" ) &
  ( LANE_PREFIX="[1min] ";  lane_1min  "$PARALLEL_WORKERS" ) &
  wait
else
  lane_5min  "$WORKERS"
  lane_15min "$WORKERS"
  lane_1min  "$WORKERS"
fi

echo "=== refresh ${TO_DATE} finished $(date '+%Y-%m-%d %H:%M:%S %Z') ==="
if [[ -s "$FAIL_FILE" ]]; then
  printf 'FAILED STAGES (%d):\n' "$(wc -l < "$FAIL_FILE" | tr -d ' ')"
  sed 's/^/  - /' "$FAIL_FILE"
  exit 1
fi
echo "ALL STAGES OK"
