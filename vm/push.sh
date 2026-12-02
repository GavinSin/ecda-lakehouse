#!/usr/bin/env bash
# Push dated raw-archive folders from the production VM to the Databricks volume.
#
# Runs nightly from ecda-databricks-push.service, separate from the production
# load, so a Databricks or token problem can never affect the live site.
#
# For each <RAW_DIR>/<YYYY-MM-DD>/ not yet pushed, oldest first:
#   1. copy every *.csv.gz to <VOLUME>/<date>/   (single-file uploads are atomic)
#   2. write <VOLUME>/<date>/_DONE last           (a folder is not atomic)
#   3. record the date in STATE_DIR
# The gates task only processes dates that have _DONE. The script stops at the
# first failed date, so dates never arrive out of order (the lakehouse is
# forward-only: a late, older date would be skipped for good).
set -euo pipefail

RAW_DIR="${ECDA_RAW_DIR:-/srv/raw_archive}"
VOLUME="${ECDA_VOLUME:-dbfs:/Volumes/workspace/raw/ecda}"
STATE_DIR="${STATE_DIRECTORY:-/var/lib/ecda-databricks-push}"  # set by systemd StateDirectory=
QUIET_MIN="${ECDA_PUSH_QUIET_MIN:-30}"  # skip folders written to in the last N minutes

: "${DATABRICKS_HOST:?DATABRICKS_HOST is not set}"
: "${DATABRICKS_TOKEN:?DATABRICKS_TOKEN is not set}"

mkdir -p "$STATE_DIR"
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT

pushed=0
for dir in "$RAW_DIR"/????-??-??/; do
  [ -d "$dir" ] || continue
  date=$(basename "$dir")
  [ -e "$STATE_DIR/$date" ] && continue

  # The production load may still be writing today's folder.
  if [ -n "$(find "$dir" -type f -mmin "-$QUIET_MIN" -print -quit)" ]; then
    echo "stop at $date: modified in the last $QUIET_MIN minutes, retry next run"
    break
  fi

  shopt -s nullglob
  files=("$dir"*.csv.gz)
  shopt -u nullglob
  if [ "${#files[@]}" -eq 0 ]; then
    echo "skip $date: no .csv.gz files"
    continue
  fi

  databricks fs mkdir "$VOLUME/$date"
  : > "$tmp"
  for f in "${files[@]}"; do
    databricks fs cp --overwrite "$f" "$VOLUME/$date/$(basename "$f")"
    printf '%s\t%s\n' "$(basename "$f")" "$(stat -c %s "$f")" >> "$tmp"
  done
  # _DONE lists each file and its size, so the gates task can check it got them all.
  databricks fs cp --overwrite "$tmp" "$VOLUME/$date/_DONE"

  touch "$STATE_DIR/$date"
  pushed=$((pushed + 1))
  echo "pushed $date (${#files[@]} files)"
done

echo "done: $pushed date(s) pushed"
