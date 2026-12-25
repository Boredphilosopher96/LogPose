#!/usr/bin/env bash
# Reruns every comparison, one system at a time, and prints the tables.
# Extra arguments go to every run, for example: ./run-all.sh -window 20s
# Set LOGPOSE_BIN to a LogPose server binary to include it.
# Set ONLY to a pattern to rerun some of them: ONLY=milvus ./run-all.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

go build -o "${TMPDIR:-/tmp}/compare" .

run() { # workload system [flags]
  if [[ "$1 $2" =~ ${ONLY:-.} ]]; then
    "${TMPDIR:-/tmp}/compare" run -workload "$1" -system "$2" "${@:3}" "${extra[@]}"
  fi
}
extra=("$@")

for system in mongodb scylladb cassandra milvus; do
  run docs "$system"
done
if [[ -n "${LOGPOSE_BIN:-}" ]]; then
  for workload in docs words sparse vectors tiny; do
    run "$workload" logpose
  done
  run vectors logpose -rows 1000000
fi
# What the vendors ship: acknowledged before the log is synced.
for system in cassandra milvus; do
  run docs "$system" -durability default
done
run words milvus
run sparse milvus
for system in milvus milvus-sq8 milvus-rabitq cassandra; do
  run vectors "$system"
done
run vectors milvus -rows 1000000
run tiny cassandra
run tiny scylladb

{
  echo "# Results"
  echo
  echo "Each JSON file holds a full run, with its settings and notes."
  echo "† marks a run where the client was close to its limit, so the server may be faster."
  echo
  "${TMPDIR:-/tmp}/compare" report results/*.json
} | tee results/README.md
