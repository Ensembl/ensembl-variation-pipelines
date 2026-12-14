#!/usr/bin/env bash
set -euo pipefail
remote=$1
src=$2
if [[ "$remote" == true ]]; then
    fetch() {
        wget -q --timeout=30 --tries=3 --retry-on-http-error=429,500,502,503,504 -O "$2" -- "$1" && test -s "$2"
    }
    fetch "$src" input.vcf.gz
    if fetch "$src.tbi" index; then
        mv index input.vcf.gz.tbi
    else
        fetch "$src.csi" input.vcf.gz.csi
    fi
else
    test -f "$src"
    ext=tbi
    if [[ ! -f "$src.tbi" ]]; then ext=csi; fi
    test -f "$src.$ext"
    ln -s "$src" input.vcf.gz
    ln -s "$src.$ext" "input.vcf.gz.$ext"
fi
