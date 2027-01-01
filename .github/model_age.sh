#!/usr/bin/env bash
# model_age.sh BRANCH MINUTES: writes old=true to GITHUB_OUTPUT if BRANCH was published longer ago than that.
# Needs GH_TOKEN and GITHUB_REPOSITORY.
#
# GitHub skips many scheduled runs. So the workflows are scheduled far more often than needed, and most of them
# end here after a few seconds.
set -euo pipefail
branch=$1 minutes=$2
old=true
# The branch has a single commit, which is replaced with every new model. Without a branch, a model is needed.
if published=$(gh api "repos/$GITHUB_REPOSITORY/commits/$branch" --jq .commit.committer.date); then
  age=$((($(date +%s) - $(date -d "$published" +%s)) / 60))
  echo "The model is $age minutes old. A new one is made after $minutes."
  if [ "$age" -lt "$minutes" ]; then old=false; fi
else
  echo "There is no model yet."
fi
echo "old=$old" >> "$GITHUB_OUTPUT"
