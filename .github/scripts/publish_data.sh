#!/usr/bin/env bash
# CI-only, explicitly invoked by a workflow. Never executed by local proof.
set -euo pipefail
file=$1
message=${2:-"daily snapshot: $file $(date -u +%F)"}
# Avoid downloading other databases on fetch/reset; git add still cleans to LFS.
export GIT_LFS_SKIP_SMUDGE=1
if [[ ${PUBLISH_DRY_RUN:-false} == true ]]; then
  echo "GIT_LFS_SKIP_SMUDGE=$GIT_LFS_SKIP_SMUDGE (fetch/reset)"
  echo "would commit: $file"
  echo "commit message: $message"
  exit 0
fi
saved=$(mktemp "${RUNNER_TEMP:?}/fleet-data.XXXXXX")
cp "$file" "$saved"
trap 'rm -f "$saved"' EXIT
git config user.email actions@github.com
git config user.name 'github-actions[bot]'
git config http.postBuffer 524288000
git config http.lowSpeedLimit 0
git config http.lowSpeedTime 999999
git lfs version
git lfs install --local
for attempt in 1 2 3 4 5 6; do
  if git fetch origin main; then
    git reset --hard origin/main
    cp "$saved" "$file"
    git add -f -- "$file"
    if ! git show ":$file" | head -c 200 | grep -q '^version https://git-lfs.github.com/spec/v1'; then
      echo "Not an LFS pointer: $file" >&2
      if [[ $attempt -lt 6 ]]; then sleep $((attempt * 10 + RANDOM % 5)); fi
      continue
    fi
    if git diff --cached --quiet; then exit 0; fi
    git commit -m "$message"
    if git push origin HEAD:main; then exit 0; fi
  fi
  if [[ $attempt -lt 6 ]]; then sleep $((attempt * 10 + RANDOM % 5)); fi
done
echo 'Publication failed after six attempts' >&2
exit 1
