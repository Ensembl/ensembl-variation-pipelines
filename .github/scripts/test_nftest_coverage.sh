#!/usr/bin/env bash
# Exercise both nf-test formats without contacting GitHub.
set -euo pipefail
report="$(dirname "$0")/nftest_coverage_comment.sh"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
export GITHUB_TOKEN=fixture GITHUB_REPOSITORY=fixture/test GITHUB_EVENT_PATH="$scratch/event"
export COVERAGE_THRESHOLD=90 COMMENT_ENABLED=true
echo '{"pull_request":{"number":1}}' > "$GITHUB_EVENT_PATH"

cat > "$scratch/curl" <<'MOCK'
#!/usr/bin/env bash
case "$*" in
    *"-X POST"*) echo POST ;;
    *"-X PATCH"*) echo PATCH ;;
    *) echo "$COMMENTS" ;;
esac
MOCK
chmod +x "$scratch/curl"
export PATH="$scratch:$PATH"
export COMMENTS='[]'
echo "COVERAGE: 90% (9 of 10)" > "$scratch/result"
bash "$report" "$scratch/result" > "$scratch/log"
grep -qx POST "$scratch/log"
export COMMENTS='[{"id":7,"body":"<!-- nf-test-coverage-report -->"}]'
echo "Status: 8 of 10 modules and workflows are covered (80.00%)" > "$scratch/result"
if bash "$report" "$scratch/result" > "$scratch/log"; then exit 1; fi
grep -qx PATCH "$scratch/log"
grep -q 'below threshold' "$scratch/log"
if COMMENT_ENABLED=false bash "$report" "$scratch/result" > "$scratch/log"; then exit 1; fi
grep -q 'below threshold' "$scratch/log"

# The CI format counts files. Reject extra checkouts even above the threshold.
echo "COVERAGE: 100% [40 of 40 files]" > "$scratch/result"
export COMMENT_ENABLED=false EXPECTED_NF_FILES=40
bash "$report" "$scratch/result" > "$scratch/log"
grep -Fq '**Files:** 40 / 40' "$scratch/log"
echo "COVERAGE: 97.56% [40 of 41 files]" > "$scratch/result"
if bash "$report" "$scratch/result" > "$scratch/log" 2>&1; then exit 1; fi
grep -q 'expected 40 tracked Nextflow files' "$scratch/log"

echo 'COVERAGE: 100% [39 of 40 files]' > "$scratch/result"
if bash "$report" "$scratch/result" > "$scratch/log" 2>&1; then exit 1; fi
grep -q 'Inconsistent' "$scratch/log"

echo 'COVERAGE: 89.99% [8999 of 10000 files]' > "$scratch/result"
if EXPECTED_NF_FILES=10000 bash "$report" "$scratch/result" > "$scratch/log"; then exit 1; fi
grep -q 'below threshold' "$scratch/log"
