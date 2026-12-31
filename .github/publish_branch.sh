#!/usr/bin/env bash
# publish_branch.sh FILE BRANCH: make FILE the only content of BRANCH. Needs TOKEN and REMOTE.
#
# It is a single commit that is replaced every time, so that the repository does not grow with every new model.
set -euo pipefail
file=$1 branch=$2
if [ ! -f "$file" ]; then
  echo "There is no new model, so the page keeps the one it has."
  exit 0
fi
folder=$(mktemp -d)
cp "$file" "$folder/"
# Tells Vercel not to build a website from this branch.
mkdir "$folder/frontend"
cp frontend/vercel.json "$folder/frontend/"
cd "$folder"
git init -q -b "$branch"
git add .
git -c user.name="github-actions[bot]" -c user.email="41898282+github-actions[bot]@users.noreply.github.com" commit -q -m "Update model"
git push -q --force "https://x-access-token:${TOKEN}@${REMOTE}" "$branch"
