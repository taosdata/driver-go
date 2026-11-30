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

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestParseTMQEndpointsInvalidInputs verifies invalid endpoint formats are rejected.
func TestParseTMQEndpointsInvalidInputs(t *testing.T) {
	tests := []struct {
		name        string
		raw         string
		errContains string
	}{
		{
			name:        "empty",
			raw:         " , , ",
			errContains: "ws.url required",
		},
		{
			name:        "invalid scheme",
			raw:         "http://127.0.0.1:6041",
			errContains: "invalid websocket endpoint scheme",
		},
		{
			name:        "missing host",
			raw:         "ws:///rest/tmq",
			errContains: "invalid websocket endpoint",
		},
		{
			name:        "invalid url syntax",
			raw:         "ws://127.0.0.1:6041%%%/x",
			errContains: "%",
		},
	}

	for i := 0; i < len(tests); i++ {
		tc := tests[i]
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseTMQEndpoints(tc.raw)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errContains)
		})
	}
}
