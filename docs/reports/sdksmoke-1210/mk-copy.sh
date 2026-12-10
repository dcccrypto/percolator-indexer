#!/bin/bash
# mk-copy.sh <name> <sdk-spec|frozen>
#  frozen     -> repo at HEAD, pnpm install --frozen-lockfile (vendored SDK, what ships)
#  npm6       -> frozen install then `pnpm add @percolatorct/sdk@6.0.0` (what the workflow does)
#  file:<tgz> -> package.json SDK dep rewritten to the scratch tarball, non-frozen offline install
set -euo pipefail
WT=/Users/khubair/agent-work/wt/J-20261210-IDX-REPORT-SDKSMOKEWORKFLOWCOVER
D=/tmp/sdksmoke-1210
N=$1; SPEC=$2
C=$D/c-$N
rm -rf "$C"; mkdir -p "$C"
(cd "$WT" && git archive HEAD) | tar -x -C "$C"
cd "$C"
if [ "$SPEC" = frozen ] || [ "$SPEC" = npm6 ]; then
  npx -y pnpm@10 install --frozen-lockfile > "$D/out/install-$N.log" 2>&1
  if [ "$SPEC" = npm6 ]; then npx -y pnpm@10 add "@percolatorct/sdk@6.0.0" >> "$D/out/install-$N.log" 2>&1; fi
else
  perl -pi -e 's#"\@percolatorct/sdk": "file:vendor/percolatorct-sdk-9.0.0-candidate.tgz"#"\@percolatorct/sdk": "'"$SPEC"'"# or 1' package.json
  grep -q "$SPEC" package.json
  npx -y pnpm@10 install --no-frozen-lockfile --prefer-offline > "$D/out/install-$N.log" 2>&1
fi
node -e "console.log('$N installed sdk', require('./node_modules/@percolatorct/sdk/package.json').version)"
shasum node_modules/@percolatorct/sdk/dist/index.js
