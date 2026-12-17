#!/usr/bin/env bash
# One run, one trust domain. Only the publisher receives the HTTPS key.
set -euo pipefail
umask 077
cd "${1:?empty private temporary directory required}"
mkdir ledger publisher mirror
for peer in publisher ledger client; do
  usage=serverAuth
  if [[ $peer == client ]]; then usage=clientAuth; fi
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=$peer" \
    -addext "subjectAltName=DNS:$peer" -addext "extendedKeyUsage=$usage" \
    -out "$peer.crt" -keyout "$peer.key" 2>/dev/null
done
openssl rand -hex 32 >token
cp ledger.key ledger.crt client.crt ledger/
cp publisher.key publisher.crt client.key client.crt ledger.crt token publisher/
cp publisher.crt client.key client.crt ledger.crt token mirror/
