#!/usr/bin/env bash
set -euo pipefail

HT="${HYPERTS_DIR:-../hyperts}"

if [ ! -d "$HT/packages" ]; then
  echo "Error: HyperTS directory not found at '$HT' (set HYPERTS_DIR to override)." >&2
  exit 1
fi

mkdir -p node_modules/@hyperts node_modules/@types node_modules/.bin

for pkg in compiler di schema simd sys threads; do
  if [ -d "$HT/packages/$pkg" ]; then
    ln -sfn "$(cd "$HT/packages/$pkg" && pwd)" "node_modules/@hyperts/$pkg"
  fi
done

if [ -d "$HT/node_modules/@types/node" ]; then
  ln -sfn "$(cd "$HT/node_modules/@types/node" && pwd)" "node_modules/@types/node"
fi

if [ -d "$HT/node_modules/typescript" ]; then
  ln -sfn "$(cd "$HT/node_modules/typescript" && pwd)" "node_modules/typescript"
fi

if [ -e "$HT/node_modules/.bin/tsc" ]; then
  ln -sfn "$(cd "$HT/node_modules/.bin" && pwd)/tsc" "node_modules/.bin/tsc"
fi

echo "Linked HyperTS dependencies from $HT into node_modules/."
