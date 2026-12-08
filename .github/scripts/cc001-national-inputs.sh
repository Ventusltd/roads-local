#!/usr/bin/env bash
set -euo pipefail
mode=${1:?preflight/classify/resume}
pin() {
  local id="$1" run="$2" size="$3" sha="$4" output="${5:-}"
  gh api "repos/$GITHUB_REPOSITORY/actions/artifacts/$id" |
    jq -e --argjson id "$id" --argjson run "$run" --argjson size "$size" --arg digest "sha256:$sha"       '.id==$id and .workflow_run.id==$run and .size_in_bytes==$size and .digest==$digest and .expired==false'
  if [[ -n "$output" ]]; then
    [[ ! -e "$output" ]]
    gh api "repos/$GITHUB_REPOSITORY/actions/artifacts/$id/zip" > "$output"
    [[ "$(stat -c%s "$output")" == "$size" ]]
    echo "$sha  $output" | sha256sum -c -
  fi
}
[[ "$mode" == preflight || "$mode" == classify || "$mode" == resume ]]
[[ "$(df -PB1 . | awk 'NR==2{print $4}')" -ge 42949672960 ]]
case "$mode" in
 preflight)
  for status in queued in_progress requested waiting pending; do
    gh api --paginate "repos/$GITHUB_REPOSITORY/actions/runs?status=$status&per_page=100" |
      jq -se --argjson own "$GITHUB_RUN_ID"       '[.[].workflow_runs[] | select(.id != $own) | select(.name|test("national.*(index|partition|topology|canonical execution|archive staging|continuation)|geograph";"i"))] | length == 0'
  done
  pin 16123172050 47957997753 1306800274 afbac6639785d555f9ebdf2ce20c2ae6907e0cc57acd9cac82d26807ed3d0455
  pin 16123203520 47957997753 981604 49bedaba0c13b0501e701595ae7660bd265cda64013c3c51a808c9130d477284
  pin 16145911623 48011930043 860502121 57775cbf8d64afca846da794c8263e872b5e71d5c1aa0623cf31ae96a0168703
  pin 16150361447 48021833518 325035452 0d16f4264af5a4112abe6a83fee701826f49f149babbe3b77de3cc54bdf72a4a
  ;;
 classify|resume)
  mkdir archive boundary-source
  pin 16145911623 48011930043 860502121 57775cbf8d64afca846da794c8263e872b5e71d5c1aa0623cf31ae96a0168703 archive/part1.zip
  pin 16150361447 48021833518 325035452 0d16f4264af5a4112abe6a83fee701826f49f149babbe3b77de3cc54bdf72a4a boundary.zip
  python - <<'PY'
from pathlib import Path
from national_node_index import extract,digest,require
for name,limit in (("boundary.geojson",600*1024**2),("boundary-receipt.json",2*1024**2)):
    extract(Path("boundary.zip"),name,Path("boundary-source")/name,limit)
require(digest(Path("boundary-source/boundary.geojson"))=="c12009ef177bf62f340bb8710ca3efb70a6181c4a53af8907ac210ec0d2a7060","normalized boundary identity")
PY
  rm boundary.zip
  if [[ "$mode" == resume ]]; then
    pin 16123172050 47957997753 1306800274 afbac6639785d555f9ebdf2ce20c2ae6907e0cc57acd9cac82d26807ed3d0455 archive/national-canonical.zip
    pin 16123203520 47957997753 981604 49bedaba0c13b0501e701595ae7660bd265cda64013c3c51a808c9130d477284 archive/national-evidence.zip
  fi
  ;;
esac
