#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Fails if [NO ISSUE] is combined with an Ext-ref: trailer in a commit or pull request.

set -euo pipefail

has_no_issue() {
  grep -iEq '\[no[[:space:]_-]+issue\]' <<< "$1"
}

has_ext_ref() {
  grep -iEq '^[[:space:]]*Ext-ref:' <<< "${1//$'\r'/}"
}

commits=()
if [[ "${EVENT_NAME:-}" == "pull_request" ]]; then
  if [[ -n "${HEAD_SHA:-}" ]] && [[ "$(git rev-parse --verify -q HEAD^2 || true)" == "$HEAD_SHA" ]]; then
    # GitHub checks out refs/pull/<n>/merge on pull_request events, whose parents are target tip and PR head.
    range="HEAD^1..HEAD^2"
  elif [[ -n "${BASE_SHA:-}" && -n "${HEAD_SHA:-}" ]]; then
    range="${BASE_SHA}..${HEAD_SHA}"
  elif git rev-parse --verify -q HEAD^2 >/dev/null 2>&1; then
    range="HEAD^1..HEAD^2"
  else
    echo "::error::Unable to determine pull request commit range"
    exit 1
  fi
  # Follow first parents only: a forward merge also brings in commits that have already landed on the older branch,
  # whose messages can no longer be changed.
  rev_list=$(git rev-list --first-parent "$range")
else
  rev_list=$(git rev-list -n 1 HEAD)
fi

if [[ -n "$rev_list" ]]; then
  mapfile -t commits <<< "$rev_list"
fi

failed=0
commits_with_ext_ref=()

for sha in "${commits[@]}"; do
  subject=$(git show -s --format=%s "$sha")
  body=$(git show -s --format=%b "$sha")
  short_sha=$(git rev-parse --short "$sha")

  if has_ext_ref "$body"; then
    commits_with_ext_ref+=("$short_sha")
    if has_no_issue "$subject"; then
      printf '::error::Commit %s has [NO ISSUE] in its subject and Ext-ref: in its body: %s\n' "$short_sha" "$subject"
      failed=1
    fi
  fi
done

if [[ "${EVENT_NAME:-}" == "pull_request" ]] && has_no_issue "${PR_TITLE:-}"; then
  if has_ext_ref "${PR_BODY:-}"; then
    echo "::error::Pull request title contains [NO ISSUE] while the pull request body contains Ext-ref:"
    failed=1
  fi
  for short_sha in "${commits_with_ext_ref[@]}"; do
    printf '::error::Pull request title contains [NO ISSUE] while commit %s contains Ext-ref: in its body\n' "$short_sha"
    failed=1
  done
fi

if (( failed )); then
  echo "::error::[NO ISSUE] cannot be combined with an Ext-ref: trailer. Reference an Apache AsterixDB issue (e.g. [ASTERIXDB-nnnn]) or remove the Ext-ref: line."
  exit 1
fi

echo "Commit message check passed (${#commits[@]} commit(s) checked)."
