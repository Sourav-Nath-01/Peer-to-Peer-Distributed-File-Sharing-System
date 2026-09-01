#!/usr/bin/env bash
# Configure and build the tracker + client into build/bin/.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"

echo
echo "Built: build/bin/tracker, build/bin/client"
