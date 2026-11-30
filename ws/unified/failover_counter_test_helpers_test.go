// Copyright (c) 2026 TAOS Data, Inc.
//
// SPDX-License-Identifier: MIT
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package unified

import "testing"

func resetGlobalConnCounterForTest(t *testing.T) {
	t.Helper()
	globalHostPortConnCounts.reset()
	t.Cleanup(func() {
		globalHostPortConnCounts.reset()
	})
}

func hostPortKeyForEndpointForTest(t *testing.T, endpoint string) string {
	t.Helper()
	key, err := endpointHostPortKey(endpoint)
	if err != nil {
		t.Fatalf("failed to parse endpoint %q: %v", endpoint, err)
	}
	return key
}

func addEndpointConnCountForTest(t *testing.T, endpoint string, times int) {
	t.Helper()
	key := hostPortKeyForEndpointForTest(t, endpoint)
	for i := 0; i < times; i++ {
		globalHostPortConnCounts.inc(key)
	}
}

func endpointConnCountForTest(t *testing.T, endpoint string) int64 {
	t.Helper()
	key := hostPortKeyForEndpointForTest(t, endpoint)
	return globalHostPortConnCounts.get(key)
}
