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
	"github.com/taosdata/driver-go/v3/ws/client"
)

// TestSwapRuntimeDoesNotChangeActiveOnOldHostPortLookupError verifies active endpoint is unchanged on early validation failure.
func TestSwapRuntimeDoesNotChangeActiveOnOldHostPortLookupError(t *testing.T) {
	c := &Client{
		failover: &failoverState{
			endpoints:         []string{"ws://a:1/ws", "ws://b:2/ws"},
			endpointHostPorts: []string{"a:1"},
			activeIndex:       1,
		},
		pendingRequests: make(map[uint64]*pendingRequest),
		closeChan:       make(chan struct{}),
	}
	existing := client.NewClient(nil, 1)
	defer existing.Close()
	c.runtime = existing

	next := client.NewClient(nil, 1)
	defer next.Close()

	oldRuntime, err := c.swapRuntime(next, 0)
	require.Nil(t, oldRuntime)
	require.ErrorIs(t, err, ErrInvalidEndpointIndex)
	require.Equal(t, 1, c.failover.active().Index)
	require.Same(t, existing, c.runtime)
}
