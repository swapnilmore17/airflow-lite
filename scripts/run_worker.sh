#!/usr/bin/env bash
set -euo pipefail

# Usage: run_worker.sh [worker_id_prefix] [workers_count]
#   run_worker.sh              -> 1 worker with random id
#   run_worker.sh pool         -> 1 worker id "pool" (single process)
#   run_worker.sh pool 4       -> 4 workers: pool-1 .. pool-4

if [ $# -ge 2 ]; then
  airflow-lite worker --worker-id "$1" --workers "$2"
elif [ $# -ge 1 ]; then
  airflow-lite worker --worker-id "$1"
else
  airflow-lite worker
fi
