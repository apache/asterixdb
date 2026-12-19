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

# Usage: report-halts.sh [directory]
#
# Surefire reports a JVM that halted itself (see ExitUtil) only as a "crash" with an exit code. The reason goes to the
# test JVM's info.log and not to the console, so print it from there, with an annotation for each halt.

set -u

find "${1:-.}" -path '*/target/*' \( -name 'info*.log' -o -name 'info*.log.gz' \) -print0 | sort -z |
while IFS= read -r -d '' log; do
  report=$(gzip -dcf "$log" | awk '
    # a message starts with "HH:mm:ss.SSS [thread]"; the lines after it, e.g. a stack trace, belong to it
    /^[0-9][0-9]:[0-9][0-9]:[0-9][0-9]\.[0-9]+ \[/ {
      show = (/ FATAL / || /JVM exiting with status [1-9]/) && !/Thread dump at halt/
      lines = 0
    }
    show && lines++ < 60')
  [[ -n $report ]] || continue
  echo "::group::Fatal errors in $log"
  echo "$report"
  echo "::endgroup::"
  grep -E 'JVM (halting|exiting) with status' <<< "$report" | sed 's/^/::error title=Test JVM halted::/'
done
exit 0
