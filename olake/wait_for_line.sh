#!/usr/bin/env bash
# Poll a growing log file for a case-insensitive pattern, with a hard timeout.
#
# Measurement 5 needs to kill OLake's sync process inside a specific,
# narrow window of its log output. `tail -F sync.log | grep -q -m1 pattern`
# looks like the obvious way to wait for that, but the pipe can hang past
# the window it was meant to catch (the reader side can lag the writer, or
# never see EOF cleanly under `docker compose run`). This polls the file's
# current contents directly instead, on a fixed interval, with a hard
# timeout so a missed pattern fails loud rather than hanging the caller.
#
#   olake/wait_for_line.sh docs/notes/data/2026-08-20-olake/sync-m5kill-1.log \
#     'sent standby status message' 30
#
# Prints to stdout: "FOUND <elapsed_s> <utc_timestamp>" or "TIMEOUT <elapsed_s>",
# exit 0 on FOUND, 1 on TIMEOUT.
set -uo pipefail

LOGFILE="${1:?path to the growing log file}"
PATTERN="${2:?grep -i pattern to wait for}"
TIMEOUT="${3:-60}"

START=$(date +%s)
while true; do
  if [ -f "${LOGFILE}" ] && command grep -q -i -- "${PATTERN}" "${LOGFILE}" 2>/dev/null; then
    echo "FOUND $(( $(date +%s) - START )) $(date -u +%FT%TZ)"
    exit 0
  fi
  if [ $(( $(date +%s) - START )) -ge "${TIMEOUT}" ]; then
    echo "TIMEOUT $(( $(date +%s) - START ))"
    exit 1
  fi
  sleep 0.1
done
