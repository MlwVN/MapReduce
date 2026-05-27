#!/usr/bin/env bash
# End-to-end smoke test for the docker-compose stack.
#
# Runs through: register → login → upload data/mapper/reducer → submit job.
# Job submission is expected to fail against the compose stack because it
# requires a real Kubernetes API — that failure is reported as a known
# limitation, not a test failure.
#
# Requirements: docker compose stack up, jq, curl.

set -euo pipefail

API="${MR_API_URL:-http://localhost:8080}"
AUTH="${AUTH_URL:-http://localhost:8001}"
USER_NAME="${MR_USER:-smoketest}"
PASS="${MR_PASS:-smoketest123}"

say() { printf "\033[1;36m[smoke]\033[0m %s\n" "$*"; }
die() { printf "\033[1;31m[smoke] FAIL:\033[0m %s\n" "$*"; exit 1; }

say "registering user $USER_NAME (ignoring 409 if already exists)"
curl -sS -X POST "$AUTH/auth/register" \
  -H 'content-type: application/json' \
  -d "{\"username\":\"$USER_NAME\",\"password\":\"$PASS\"}" \
  -o /dev/null -w "  register: %{http_code}\n" || true

say "logging in"
TOKEN=$(curl -sS -X POST "$API/api/login" \
  -H 'content-type: application/json' \
  -d "{\"username\":\"$USER_NAME\",\"password\":\"$PASS\"}" \
  | jq -r .access_token)
[ -n "$TOKEN" ] && [ "$TOKEN" != "null" ] || die "no token returned"
say "got token (${#TOKEN} chars)"

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
printf 'hello world\nhello mapreduce\n' > "$TMP/data.txt"
cp examples/word_count_mapper.py "$TMP/mapper.py"
cp examples/word_count_reducer.py "$TMP/reducer.py"

announce() {
  local kind=$1 file=$2
  local size; size=$(wc -c < "$file" | tr -d ' ')
  curl -sS -X POST "$API/api/${kind}?size=${size}&filename=$(basename "$file")" \
    -H "authorization: Bearer $TOKEN"
}

upload() {
  local kind=$1 file=$2
  say "announcing $kind"
  local resp; resp=$(announce "$kind" "$file")
  local url; url=$(echo "$resp" | jq -r .upload_url)
  local bucket; bucket=$(echo "$resp" | jq -r .bucket)
  local obj; obj=$(echo "$resp" | jq -r .object_path)
  [ "$url" != "null" ] || die "announce returned no upload_url: $resp"
  say "uploading to $bucket/$obj"
  curl -sS -X PUT --data-binary "@$file" "$url" > /dev/null
  echo "$bucket $obj"
}

read -r DATA_BUCKET DATA_OBJ   < <(upload data    "$TMP/data.txt")
read -r MAP_BUCKET  MAP_OBJ    < <(upload mappers "$TMP/mapper.py")
read -r RED_BUCKET  RED_OBJ    < <(upload reducers "$TMP/reducer.py")

say "submitting job (expected to fail in compose — no K8s)"
set +e
resp=$(curl -sS -X POST "$API/api/jobs" \
  -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d "$(cat <<JSON
{
  "num_mappers": 2,
  "num_reducers": 1,
  "input_bucket": "$DATA_BUCKET", "input_path": "$DATA_OBJ",
  "mapper_bucket": "$MAP_BUCKET", "mapper_path": "$MAP_OBJ",
  "reducer_bucket": "$RED_BUCKET", "reducer_path": "$RED_OBJ",
  "output_bucket": "mr-output", "output_path": "smoketest/out"
}
JSON
)")
code=$?
set -e
echo "  response: $resp"
if echo "$resp" | grep -q "failed to launch master job"; then
  say "PASS — everything up to K8s Job creation works end-to-end"
  say "      (the K8s error is expected without a real cluster)"
elif echo "$resp" | jq -e .job_id > /dev/null 2>&1; then
  say "PASS — job actually launched (you must be running against a cluster)"
else
  die "unexpected response: $resp"
fi
