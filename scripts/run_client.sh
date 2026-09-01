#!/usr/bin/env bash
# Usage: scripts/run_client.sh <listen_ip:listen_port>
# Starts a client that listens for peer piece requests on the given
# address and connects to the trackers in config/tracker_info.txt.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 <listen_ip:listen_port>" >&2
  echo "Example: $0 127.0.0.1:6065" >&2
  exit 1
fi

exec build/bin/client "$1" config/tracker_info.txt
