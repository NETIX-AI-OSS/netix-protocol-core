#!/usr/bin/env bash
# Runs each Kani harness (see FORMAL.md) on its own under an RSS and wall-clock budget.
# Usage: kani.sh [harness-name-filter]   env: KANI_MAX_RSS_MB (2500), KANI_MAX_SECS (300), KANI_ARGS (extra flags)
set -uo pipefail

cd "$(dirname "$0")/../.." || exit 1
max_rss_kb=$(( ${KANI_MAX_RSS_MB:-2500} * 1024 ))
max_secs=${KANI_MAX_SECS:-300}
filter=${1:-}
logs=target/kani-logs
results=$logs/results.tsv
mkdir -p "$logs"
printf 'package\tharness\tresult\tseconds\tpeak_rss_mb\n' > "$results"

descendants() {
  local child
  for child in $(pgrep -P "$1"); do
    echo "$child"
    descendants "$child"
  done
}

kill_tree() {
  local pids
  pids="$(descendants "$1") $1"
  # shellcheck disable=SC2086 # one argument per PID
  kill -TERM $pids 2>/dev/null
  sleep 1
  # shellcheck disable=SC2086
  kill -KILL $pids 2>/dev/null
}

harnesses() {
  find "crates/$1/src" -name '*.rs' -exec awk '
    /#\[kani::proof\]/ { proof = 1 }
    proof && match($0, /fn [a-z0-9_]+\(/) { print substr($0, RSTART + 3, RLENGTH - 4); proof = 0 }
  ' {} +
}

failed=0
for package in proto-bacnet proto-modbus; do
  for harness in $(harnesses "$package"); do
    [[ -n "$filter" && "$harness" != *"$filter"* ]] && continue
    log=$logs/$package-$harness.log
    # shellcheck disable=SC2086 # KANI_ARGS holds several flags
    cargo kani -p "$package" --features sim,republish -Z stubbing --harness "$harness" ${KANI_ARGS:-} > "$log" 2>&1 &
    pid=$!
    start=$SECONDS
    peak=0
    peak_comm=-
    over=""
    while kill -0 "$pid" 2>/dev/null; do
      pids=$(descendants "$pid" | paste -sd, -)
      if [[ -n "$pids" ]]; then
        read -r rss comm < <(ps -o rss=,comm= -p "$pids" 2>/dev/null | sort -n | tail -1)
        (( ${rss:-0} > peak )) && peak=${rss:-0} && peak_comm=${comm##*/}
      fi
      if (( peak > max_rss_kb )); then
        over="$peak_comm rss > ${KANI_MAX_RSS_MB:-2500} MB"
      elif (( SECONDS - start > max_secs )); then
        over="time > ${max_secs} s"
      fi
      if [[ -n "$over" ]]; then
        kill_tree "$pid"
        break
      fi
      sleep 1
    done
    wait "$pid" 2>/dev/null
    seconds=$(( SECONDS - start ))
    checked=$(grep -c '^Checking harness' "$log")
    if [[ -n "$over" ]]; then
      result="OVER BUDGET ($over)"
    elif (( checked > 1 )); then
      result="ERROR (filter matched $checked harnesses)"
    elif grep -q 'VERIFICATION:- SUCCESSFUL' "$log"; then
      result=SUCCESSFUL
    elif grep -q 'VERIFICATION:- FAILED' "$log"; then
      result=FAILED
    else
      result=ERROR
    fi
    [[ "$result" == SUCCESSFUL ]] || failed=1
    peak_mb=$(( peak / 1024 ))
    printf '%s\t%s\t%s\t%s\t%s\n' "$package" "$harness" "$result" "$seconds" "$peak_mb" >> "$results"
    printf '%-13s %-58s %-28s %4ss %5s MB\n' "$package" "$harness" "$result" "$seconds" "$peak_mb"
  done
done
exit "$failed"
