#!/usr/bin/env bash
# Download to a private Nextflow task directory. Only expose a complete pair.
set -euo pipefail

fetch() {
    wget -q --timeout=30 --tries=3 --retry-on-http-error=429,500,502,503,504 \
        -O "$2" -- "$1" && test -s "$2"
}

url=$1
base=${url%%\?*}
query=${url#"$base"}
fetch "$url" input.vcf.gz || { echo "Cannot download VCF" >&2; exit 1; }
for kind in tbi csi; do
    if fetch "$base.$kind$query" index; then
        mv index "input.vcf.gz.$kind"
        exit 0
    fi
done
echo "Cannot download a non-empty TBI or CSI" >&2
exit 1
