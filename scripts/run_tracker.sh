#!/usr/bin/env bash
# Usage: scripts/run_tracker.sh <1|2>
# Starts one of the two replicated trackers defined in config/tracker_info.txt.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 <tracker_no: 1|2>" >&2
  exit 1
fi

exec build/bin/tracker config/tracker_info.txt "$1"
