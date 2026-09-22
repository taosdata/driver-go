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

func TestNotifyPendingRequestClosedPreservesBufferedResponse(t *testing.T) {
	ch := make(chan []byte, 1)
	want := []byte(`{"req_id":1}`)
	ch <- want

	notifyPendingRequestClosed(&pendingRequest{reqID: 1, channel: ch})

	select {
	case got := <-ch:
		require.Equal(t, want, got)
	default:
		t.Fatal("expected buffered response to remain available")
	}
}

func TestNotifyPendingRequestClosedKeepsNilMarkerBuffered(t *testing.T) {
	ch := make(chan []byte, 1)
	ch <- nil

	notifyPendingRequestClosed(&pendingRequest{reqID: 2, channel: ch})

	select {
	case got := <-ch:
		require.Nil(t, got)
	default:
		t.Fatal("expected nil marker to remain buffered")
	}
}
