#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export GITHUB_EVENT_PATH="$tmp/event" GITHUB_TOKEN=fixture GITHUB_REPOSITORY=test/repo
echo '{"pull_request":{"number":1}}' > "$GITHUB_EVENT_PATH"
printf 'SF:one.py\nLF:10\nLH:8\nend_of_record\nSF:two.py\nLF:30\nLH:29\nend_of_record\n' > "$tmp/report"
cat > "$tmp/curl" <<'SH'
#!/usr/bin/env bash
case "$*" in
  *"-X "*) echo "$@" ;;
  *) echo "$COMMENTS" ;;
esac
SH
chmod +x "$tmp/curl"
export PATH="$tmp:$PATH"
export COMMENTS='[]'
result=$(bash py_coverage_comment.sh "$tmp/report")
[[ "$result" == *"-X POST"* && "$result" == *"92.50%"* ]]
export COMMENTS='[{"id":7,"body":"<!-- python-lcov-coverage-report -->"}]'
result=$(bash py_coverage_comment.sh "$tmp/report")
[[ "$result" == *"-X PATCH"* && "$result" == *"/comments/7"* ]]
! bash py_coverage_comment.sh /dev/null || exit 1
