#!/usr/bin/env bash
# End-to-end demo: start a scheduler + worker, enqueue jobs, watch them get
# processed, then clean everything up. One command to confirm the whole system
# works:
#
#     ./scripts/demo.sh
#
# Uses the project venv at .venv by default (override with PYTHON=... ).
set -euo pipefail
cd "$(dirname "$0")/.."

PY="${PYTHON:-.venv/bin/python}"
ADDR="127.0.0.1:7654"
DB="$(mktemp -t yantra-demo).db"

SCHED_PID=""
WORKER_PID=""
cleanup() {
  [[ -n "$WORKER_PID" ]] && kill "$WORKER_PID" 2>/dev/null || true
  [[ -n "$SCHED_PID" ]] && kill "$SCHED_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -f "$DB" "$DB"-wal "$DB"-shm 2>/dev/null || true
}
trap cleanup EXIT

echo "== starting scheduler (db=$DB) =="
"$PY" -m yantra.cmd.scheduler --addr "$ADDR" --db "$DB" &
SCHED_PID=$!
sleep 1.5

echo "== starting worker =="
"$PY" -m yantra.cmd.worker --addr "$ADDR" --queues default --id demo-worker &
WORKER_PID=$!
sleep 1.5

echo "== enqueuing 3 jobs =="
"$PY" scripts/enqueue.py --addr "$ADDR" --count 3 --payload "hello from yantra"

echo "== waiting for the worker to process them =="
sleep 2

echo "== final queue stats (expect done=3) =="
"$PY" scripts/enqueue.py --addr "$ADDR" --count 0

echo "== demo complete; stopping scheduler + worker =="
