#!/usr/bin/env bash
# Pushes a branch pair whose diff is only what people changed in an upstream merge. See SYNCING.md.
set -euo pipefail

merge=${1:?usage: gisual-sync-review.sh <sync-merge-commit> <name> [head]}
name=${2:?usage: gisual-sync-review.sh <sync-merge-commit> <name> [head]}
head=${3:-$merge}
remote=${REMOTE:-origin}

ours=$(git rev-parse --verify "$merge^1")
theirs=$(git rev-parse --verify "$merge^2")

# merge-tree exits 1 when there are conflicts; the tree then holds the conflict markers.
status=0
out=$(git merge-tree --write-tree --messages "$ours" "$theirs") || status=$?
[ "$status" -le 1 ] || exit "$status"
tree=${out%%$'\n'*}

base=$(git commit-tree "$tree" -p "$ours" -m "Automatic merge of $theirs, conflicts unresolved")
review=$(git commit-tree "$head^{tree}" -p "$base" -m "Resolutions and fixes in $(git rev-parse "$head")")

git --no-pager diff --stat "$base" "$review"
git push --atomic --force "$remote" "$base:refs/heads/sync-review/$name-base" "$review:refs/heads/sync-review/$name"
echo "Open the review MR: sync-review/$name -> sync-review/$name-base"
