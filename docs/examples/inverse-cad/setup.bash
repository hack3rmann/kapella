#!/usr/bin/env bash
set -euo pipefail

cd "${KAPELLA_ENV:?}"
export GIT_TERMINAL_PROMPT=0
if [[ -d gml_private/.git ]]; then
    git -C gml_private pull --ff-only origin main
else
    git clone --single-branch --branch main -- "${GML_REPO_URL:?}" gml_private
fi
git -C gml_private submodule sync --recursive
git -C gml_private submodule update --init --recursive

cd gml_private/side_projects/inverse_CAD
cmake -S . -B build_release -DCMAKE_BUILD_TYPE=Release -DUSE_VULKAN=OFF \
    -DLITERT_WARNINGS_AS_ERRORS=OFF -DCMAKE_POLICY_VERSION_MINIMUM=3.5
cmake --build build_release --target icad_opt --parallel "${CMAKE_BUILD_PARALLEL_LEVEL:-2}"
test -x ./icad_opt
