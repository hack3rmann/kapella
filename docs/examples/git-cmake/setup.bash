#!/usr/bin/env bash
set -euo pipefail

if [[ -d src/.git ]]; then
    git -C src pull --ff-only origin main
else
    git clone --branch main -- "$REPO_URL" src
fi
cmake -S src -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target model-tool
