#!/usr/bin/env bash
# Terraform external data source: download a zip and check its SHA-256.
# Reads {"url": ..., "sha256": ..., "dest": ...} on stdin, prints {"path": ...}.
# Needs bash, curl, python3 (to read the JSON) and sha256sum or shasum.
set -euo pipefail

read_query() {
  python3 -c 'import json,sys; q=json.load(sys.stdin); print(q["url"]); print(q["sha256"]); print(q["dest"])'
}
{ read -r url; read -r expected; read -r dest; } < <(read_query)

if [ "$expected" = "missing" ]; then
  echo "package_sha256 is required when the module downloads the zip (copy it from the release's .sha256 file)" >&2
  exit 1
fi

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
  else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

if [ ! -f "$dest" ] || [ "$(sha256 "$dest")" != "$expected" ]; then
  mkdir -p "$(dirname "$dest")"
  # A file of its own per run: several module instances (one per org) may fetch the same zip at once.
  tmp="$(mktemp "$dest.XXXXXX")"
  if ! curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 --output "$tmp" "$url"; then
    rm -f "$tmp"
    echo "could not download $url" >&2
    exit 1
  fi
  actual="$(sha256 "$tmp")"
  if [ "$actual" != "$expected" ]; then
    rm -f "$tmp"
    echo "SHA-256 mismatch for $url: expected $expected, got $actual" >&2
    exit 1
  fi
  mv "$tmp" "$dest"
fi

python3 -c 'import json,sys; print(json.dumps({"path": sys.argv[1]}))' "$dest"
