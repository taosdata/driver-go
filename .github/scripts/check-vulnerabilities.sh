#!/usr/bin/env bash

# Copyright (c) 2022 TAOS Data, Inc.
# SPDX-License-Identifier: MIT
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in
# all copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

set -euo pipefail

report=govulncheck.out
set +e
govulncheck -show verbose -test ./... | tee "$report"
pipeline_status=("${PIPESTATUS[@]}")
set -e

if (( pipeline_status[1] != 0 )); then
  echo "Failed to write $report (tee status ${pipeline_status[1]})" >&2
  exit 1
fi

# govulncheck exits 3 for reachable vulnerabilities and 0 for a completed
# scan without reachable findings. Verbose mode can report findings on exit 0.
scan_status=${pipeline_status[0]}
if (( scan_status != 0 && scan_status != 3 )); then
  echo "govulncheck exited with status $scan_status" >&2
  exit 1
fi

# Remove this exception once the Gorilla WebSocket fix can be used with the
# supported Go toolchains. The upstream fix requires Go 1.20, while this
# module still supports Go 1.14. Keep the full finding in the report.
waived=false
waived_header='^Vulnerability #[0-9]+: GO-2026-6278$'
while IFS= read -r line || [[ -n "$line" ]]; do
  if [[ "$line" == "Vulnerability #"* ]]; then
    if [[ ! "$line" =~ $waived_header ]]; then
      echo "Vulnerabilities found (see $report)" >&2
      exit 1
    fi
    waived=true
  fi
done < "$report"

if [[ "$waived" == true ]]; then
  echo "Temporarily waived GO-2026-6278 for Go 1.14 compatibility (see $report)"
elif (( scan_status == 3 )); then
  echo "govulncheck exited with status 3 without a recognized finding in $report" >&2
  exit 1
else
  echo "No vulnerabilities found"
fi
