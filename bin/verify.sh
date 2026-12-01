#!/usr/bin/env bash
# Every gate this repository claims, run in one command.
#
#   bash bin/verify.sh
#
# Exit 0 only when all gates pass. Each gate prints PASS or FAIL, and the last line is
# RESULT: PASS or RESULT: FAIL, so CI and a human read the same thing.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1

CHECKS=0
FAILED=0
PY="${PYTHON:-python3}"
[ -x "$(command -v "$PY" 2>/dev/null)" ] || PY=python3
export PYTHONPATH="$PWD/src${PYTHONPATH:+:$PYTHONPATH}"

gate() {
  local name="$1"
  shift
  CHECKS=$((CHECKS + 1))
  if "$@" >/tmp/gdlq-gate.log 2>&1; then
    printf 'PASS  %s\n' "$name"
  else
    printf 'FAIL  %s\n' "$name"
    sed 's/^/      /' /tmp/gdlq-gate.log | tail -25
    FAILED=$((FAILED + 1))
  fi
}

gate "ruff lint"        ruff check src tests examples
gate "ruff format"      ruff format --check src tests examples
gate "mypy --strict"    "$PY" -m mypy --strict src/gdlq
gate "pytest + coverage" "$PY" -m pytest -q --cov=gdlq --cov-report=term-missing

"$PY" -m gdlq.demo >/tmp/gdlq-demo.txt 2>/dev/null
CHECKS=$((CHECKS + 1))
if diff -u bin/demo-output.txt /tmp/gdlq-demo.txt >/tmp/gdlq-demo.diff 2>&1; then
  printf 'PASS  demo transcript matches bin/demo-output.txt\n'
else
  printf 'FAIL  demo transcript drifted from bin/demo-output.txt\n'
  sed 's/^/      /' /tmp/gdlq-demo.diff | head -30
  FAILED=$((FAILED + 1))
fi

gate "example: retry until success" "$PY" examples/retry_until_success.py
gate "example: permanent failure to dlq" "$PY" examples/permanent_failure_to_dlq.py
gate "CLI --help"       "$PY" -m gdlq --help

CHECKS=$((CHECKS + 1))
if "$PY" -m gdlq --version >/dev/null 2>&1; then
  printf 'PASS  CLI --version\n'
else
  printf 'FAIL  CLI --version\n'
  FAILED=$((FAILED + 1))
fi

printf '\n%d checks, %d failed\n' "$CHECKS" "$FAILED"
if [ "$FAILED" -eq 0 ]; then
  echo "RESULT: PASS"
  exit 0
fi
echo "RESULT: FAIL"
exit 1
