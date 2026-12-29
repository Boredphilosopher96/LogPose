#!/usr/bin/env bash
# Reruns every comparison, one system at a time, and prints the tables.
# Extra arguments go to every run, for example: ./run-all.sh -window 20s
# Set LOGPOSE_BIN to a LogPose server binary to include it.
# Set RUNS to the number of rounds, 3 by default.
# Set ONLY to a pattern to rerun some of them: ONLY=milvus ./run-all.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

go build -o "${TMPDIR:-/tmp}/compare" .

run() { # workload system [flags]
  if [[ "$1 $2" =~ ${ONLY:-.} ]]; then
    "${TMPDIR:-/tmp}/compare" run -workload "$1" -system "$2" -repeat "$n" "${@:3}" "${extra[@]}" ||
      echo "FAILED: $1 $2 ${*:3}" >&2 # the other runs still count
  fi
}
extra=("$@")

# Rounds, not one system three times: a noisy spell on the machine then hits all of them.
for n in $(seq "${RUNS:-3}"); do
  for system in mongodb scylladb cassandra cassandra-mmap milvus; do
    run docs "$system"
  done
  run docs cassandra -rows 8000000 -memory 6144 # more data than memory
  if [[ -n "${LOGPOSE_BIN:-}" ]]; then
    for workload in docs words sparse vectors tiny; do
      run "$workload" logpose
    done
    run docs logpose -rows 8000000 -memory 6144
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
  run vectors milvus -rows 1000000 -build-cpus 0-3
  run vectors milvus-rabitq -rows 1000000
  run tiny cassandra
  run tiny scylladb
done

"${TMPDIR:-/tmp}/compare" report results/*.json > results/README.md
