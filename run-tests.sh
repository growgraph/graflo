#!/usr/bin/env bash
set -euo pipefail

# Usage:
#   ./run-tests.sh
#   ./run-tests.sh memgraphs postgres
#   ./run-tests.sh tigergraphs arangos
#   ./run-tests.sh --run-performance
#   ./run-tests.sh --run-tigergraph --run-nebula tigergraphs nebulas
#   ./run-tests.sh --run-all
#   ./run-tests.sh --show-skipped arangos
#   ./run-tests.sh --only-tigergraph
#   ./run-tests.sh --only-tigergraph -- -k "loaded_version or imported_bundle"
#   ./run-tests.sh --offline
#   ./run-tests.sh --quick

ROOT="test/db"
LOG_DIR="${TMPDIR:-/tmp}/graflo-test-logs-$$"
mkdir -p "$LOG_DIR"

# Every job is fanned out into the background with its output redirected, so a
# wedged suite used to be indistinguishable from a slow one: no terminal output,
# and `wait` below blocks forever. Bound each job instead.
#
# SIGINT rather than SIGTERM: pytest traps it and still prints the results it
# collected, which is what tells you *which* test hung. --kill-after covers the
# case where pytest itself is the thing that is stuck.
SUITE_TIMEOUT="${SUITE_TIMEOUT:-1800}"
TIMEOUT_BIN=""
if command -v timeout >/dev/null 2>&1; then
  TIMEOUT_BIN="timeout --signal=INT --kill-after=60 ${SUITE_TIMEOUT}"
else
  echo "warning: GNU timeout not found; suites will run unbounded" >&2
fi

# Default suites (safe-ish parallelism: backend-level only)
suites=()
pytest_opts=()
# Set by --show-skipped: list every skip with its reason (a suite whose service is
# down, or whose marker was not enabled, skips rather than fails).
show_skipped=0
# Set by --only-<backend>: those suites alone, without the non-db tests and the
# cross-backend suites.
only=0
# Set by --run-performance (or --run-all): the performance-marked tests run in a
# last phase, one suite at a time, after everything else has finished.
run_perf=0
# Set by --offline (and --quick): only the tests that need no running service.
offline=0
# Set by --quick: --offline without the tests marked heavy.
quick=0

# The suite directory of the backend that --only-<backend> names.
suite_of() {
  case "$1" in
    memgraph|memgraphs) echo memgraphs ;;
    postgres) echo postgres ;;
    tigergraph|tigergraphs) echo tigergraphs ;;
    arango|arangos) echo arangos ;;
    falkordb|falkordbs) echo falkordbs ;;
    neo4j|neo4js) echo neo4js ;;
    nebula|nebulas) echo nebulas ;;
    grafeo|grafeos) echo grafeos ;;
    hydradb|hydradbs) echo hydradbs ;;
    *) return 1 ;;
  esac
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --run-performance)
      run_perf=1
      shift
      ;;
    --run-nebula|--run-kafka|--run-tigergraph|--reset)
      pytest_opts+=("$1")
      shift
      ;;
    --run-all)
      run_perf=1
      pytest_opts+=(--run-nebula --run-kafka --run-tigergraph)
      shift
      ;;
    --offline)
      offline=1
      shift
      ;;
    --quick)
      offline=1
      quick=1
      shift
      ;;
    --show-skipped)
      pytest_opts+=(-rs)
      show_skipped=1
      shift
      ;;
    --only-*)
      if ! suite=$(suite_of "${1#--only-}"); then
        echo "Unknown backend in $1; see --help" >&2
        exit 2
      fi
      suites+=("$suite")
      only=1
      # A backend whose live tests sit behind a marker would otherwise skip them all.
      case "$suite" in
        tigergraphs) pytest_opts+=(--run-tigergraph) ;;
        nebulas) pytest_opts+=(--run-nebula) ;;
      esac
      shift
      ;;
    --)
      shift
      pytest_opts+=("$@")
      break
      ;;
    -h|--help)
      cat <<'EOF'
Usage:
  ./run-tests.sh [OPTIONS] [DB_SUITES...] [-- PYTEST_ARGS...]

DB_SUITES:
  memgraphs postgres tigergraphs arangos falkordbs neo4js nebulas grafeos hydradbs
  Named suites run together with the non-db tests and the cross-backend suites.

OPTIONS:
  --only-<backend>   Run this backend's suite alone: no non-db tests, no
                     cross-backend suites. Repeatable. <backend> is one of
                     memgraph postgres tigergraph arango falkordb neo4j nebula
                     grafeo hydradb. --only-tigergraph and --only-nebula also turn on
                     --run-tigergraph and --run-nebula.
  --run-performance  Include tests marked performance. They run last, one suite
                     at a time, so their throughput and connection-pool
                     numbers are not measured against the other suites' load
  --run-nebula       Include tests marked nebula
  --run-kafka        Include tests marked kafka
  --run-tigergraph   Include live TigerGraph tests (adds minutes: every schema
                     change and graph drop takes seconds there)
  --run-all          All of the above: performance, nebula, kafka, tigergraph
  --offline          Only the tests that need no running service: everything
                     outside test/db, test/data_source and test/object_storage,
                     across every core, quiet. Prints the summary and the
                     failures; the full output is in the log. Re-run what
                     failed with: uv run pytest --lf --lfnf=none
  --quick            --offline without the tests marked heavy
  --show-skipped     List every skipped test with its reason
  --reset            Enable reset fixture behavior
  -h, --help         Show this help
  -- PYTEST_ARGS     Passed to every pytest run, e.g. -- -k "bundle or version"

ENVIRONMENT:
  SUITE_TIMEOUT      Seconds before a suite is interrupted (default 1800)
  OTHER_WORKERS      xdist workers for the non-db suites (default auto)
EOF
      exit 0
      ;;
    *)
      suites+=("$1")
      shift
      ;;
  esac
done

if [ "$offline" -eq 1 ] && { [ "${#suites[@]}" -gt 0 ] || [ "$run_perf" -eq 1 ]; }; then
  echo "--offline and --quick take no DB suite and no --run-performance" >&2
  exit 2
fi

if [ "${#suites[@]}" -eq 0 ] && [ "$offline" -eq 0 ]; then
  suites=(memgraphs postgres tigergraphs arangos falkordbs neo4js nebulas grafeos hydradbs)
fi

# Each job runs through `bash -lc`, so every option is quoted once here: a
# passed-through argument with spaces (-k "a or b") stays one argument.
opts=""
if [ "${#pytest_opts[@]}" -gt 0 ]; then
  opts=$(printf '%q ' "${pytest_opts[@]}")
fi

pids=()
names=()
logs=()

run_suite() {
  local name="$1"
  local command="$2"
  local log_file="${LOG_DIR}/${name}.log"

  # Print the log path up front, not just at the end of the run: a suite that
  # stalls is only diagnosable if you can tail it while it is still stuck.
  echo "==> Starting ${name} (log: ${log_file})"
  bash -lc "${TIMEOUT_BIN} $command" >"$log_file" 2>&1 &
  pids+=("$!")
  names+=("$name")
  logs+=("$log_file")
}

for s in "${suites[@]}"; do
  path="${ROOT}/${s}"
  if [ ! -d "$path" ]; then
    echo "Skipping unknown suite: $s" >&2
    continue
  fi
  run_suite "db-${s}" "uv run pytest $(printf '%q' "$path") ${opts}"
done

# Run all non-db tests as a separate job, across every core (pytest-xdist is a
# dev dependency). It is CPU-bound while the db suites mostly wait on their
# containers; OTHER_WORKERS caps its workers when the two contend.
if [ "$offline" -eq 1 ]; then
  # log_cli prints a line per test; off here, so the log stays readable.
  offline_opts="--ignore=test/db --ignore=test/data_source --ignore=test/object_storage -q -o log_cli=false"
  if [ "$quick" -eq 1 ]; then
    offline_opts+=" -m $(printf '%q' 'not heavy')"
  fi
  run_suite "offline-tests" "uv run pytest test ${offline_opts} -n ${OTHER_WORKERS:-auto} --dist=loadgroup ${opts}"
elif [ "$only" -eq 0 ] && [ -d "test" ]; then
  run_suite "other-tests" "uv run pytest test --ignore=test/db -n ${OTHER_WORKERS:-auto} --dist=loadgroup ${opts}"
fi

fail=0

# Run one job and wait for it.
run_alone() {
  run_suite "$1" "$2"
  reap
}

reap() {
  for i in "${!pids[@]}"; do
    pid="${pids[$i]}"
    name="${names[$i]}"
    log_file="${logs[$i]}"
    status=0
    wait "$pid" || status=$?
    if [ "$status" -eq 0 ]; then
      echo "✅ ${name} passed (log: ${log_file})"
      echo "    $(tail -n 1 "$log_file")"
      if [ "$show_skipped" -eq 1 ]; then
        skipped=$(grep '^SKIPPED' "$log_file" || true)
        if [ -n "$skipped" ]; then
          echo "${skipped}" | sed 's/^/    /'
        fi
      fi
    else
      # 124 is GNU timeout's "the command was still running". Worth calling out
      # separately: a timeout means a hang to investigate, not a failed assertion.
      if [ "$status" -eq 124 ]; then
        echo "⏱️  ${name} TIMED OUT after ${SUITE_TIMEOUT}s (log: ${log_file})"
        echo "    pytest was interrupted; the tail below shows where it was."
        echo "    Raise the budget with SUITE_TIMEOUT=<seconds> if this is expected."
      else
        echo "❌ ${name} failed with exit ${status} (log: ${log_file})"
      fi
      # A failed run's short summary names every failure; the tracebacks stay
      # in the log. A run cut short has no summary, so its tail is shown.
      if [ "$status" -ne 124 ] && grep -q '= short test summary info =' "$log_file"; then
        echo "--- ${name} (short test summary) ---"
        sed -n '/= short test summary info =/,$p' "$log_file"
      else
        echo "--- ${name} (last 60 lines) ---"
        tail -n 60 "$log_file"
      fi
      echo "--- end ${name} ---"
      fail=1
    fi
  done
  pids=()
  names=()
  logs=()
}

reap

# Cross-backend suites live at the root of test/db rather than in a per-backend
# directory, so the loop above never reaches them and `--ignore=test/db` excludes
# them too. Without this job they run only when invoked by hand.
#
# They run *after* the per-backend jobs, not alongside them, because by
# definition they touch every backend at once. Parallelism here is only safe
# where each suite owns a namespace, and Neo4j and Memgraph have none to own:
# a cross-backend `recreate_schema=True` issues a database-wide wipe that
# deletes whatever the per-backend suite just ingested. The two jobs were
# racing for one database, and the loser reported a data bug.
cross_backend_files=$(printf '%s ' "${ROOT}"/test_*.py)
if [ "$only" -eq 0 ] && [ "$offline" -eq 0 ] && [ -n "${cross_backend_files// /}" ]; then
  run_suite "db-cross-backend" "uv run pytest ${cross_backend_files} ${opts}"
  reap
fi

# Performance tests measure throughput and connection-pool limits, so they run
# by themselves: alongside the other suites they compete for the same servers
# and the CPU, and fail their floors for reasons that are not theirs.
# pytest exits 5 when a suite has no performance test; that is a pass here.
if [ "$run_perf" -eq 1 ]; then
  perf_opts="-m performance --run-performance ${opts}"
  no_tests_ok='; rc=$?; [ "$rc" -eq 5 ] && rc=0; exit "$rc"'
  for s in "${suites[@]}"; do
    path="${ROOT}/${s}"
    [ -d "$path" ] || continue
    run_alone "perf-db-${s}" "uv run pytest $(printf '%q' "$path") ${perf_opts}${no_tests_ok}"
  done
  if [ "$only" -eq 0 ] && [ -d "test" ]; then
    run_alone "perf-other-tests" "uv run pytest test --ignore=test/db ${perf_opts}${no_tests_ok}"
  fi
fi

echo "Logs written to: ${LOG_DIR}"
exit "$fail"
