#!/usr/bin/env bash
# Only the Miniflare child needs the newer loader. Never replace system
# libraries, change LD_LIBRARY_PATH, or install packages on the shared host.
set -euo pipefail
binary="$GITHUB_WORKSPACE/node_modules/@cloudflare/workerd-linux-64/bin/workerd"
test -x "$binary"
if version=$("$binary" --version 2>&1); then
  printf '%s\n' "$version"
  exit 0
fi
if [[ "$version" != *GLIBC_* ]]; then
  echo "::error::workerd failed its startup check"
  exit 1
fi
umask 077
runtime=$(mktemp -d "$RUNNER_TEMP/chatbot-workerd.XXXXXXXX")
cd "$runtime"
# Debian bookworm, amd64, libc6 2.36-9+deb12u14. Pin both version and digest.
curl --proto '=https' --fail --silent --show-error --retry 2 --max-time 90 \
  https://deb.debian.org/debian/pool/main/g/glibc/libc6_2.36-9+deb12u14_amd64.deb -o libc6.deb
echo 'ba4f88f73dbc3ae9055f3c20f4523bfdbaf1ad13ff95e258924f77d20b4fbedf  libc6.deb' | sha256sum --check
dpkg-deb -x libc6.deb .
ln -s "$binary" workerd.bin
cat > workerd <<'WRAPPER'
#!/bin/bash
set -eu
libs="${0%/*}/lib/x86_64-linux-gnu"
exec "$libs/ld-linux-x86-64.so.2" --library-path "$libs" \
  "${0%/*}/workerd.bin" "$@"
WRAPPER
chmod 700 workerd
"$runtime/workerd" --version
printf 'MINIFLARE_WORKERD_PATH=%s/workerd\n' "$runtime" >> "$GITHUB_ENV"
