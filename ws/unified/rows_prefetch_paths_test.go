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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestResultSetNextRawBlockUsesPrefetchedResult verifies prefetched block path resets prefetch state.
func TestResultSetNextRawBlockUsesPrefetchedResult(t *testing.T) {
	ch := make(chan fetchRawBlockResult, 1)
	ch <- fetchRawBlockResult{
		block:     []byte{1, 2, 3},
		completed: false,
	}

	rs := &ResultSet{
		prefetching: true,
		prefetchCh:  ch,
	}

	block, completed, err := rs.nextRawBlock()
	require.NoError(t, err)
	require.Equal(t, []byte{1, 2, 3}, block)
	require.False(t, completed)
	require.False(t, rs.prefetching)
	require.Nil(t, rs.prefetchCh)
}

// TestResultSetFetchBlockPropagatesPrefetchError verifies fetchBlock returns prefetch error.
func TestResultSetFetchBlockPropagatesPrefetchError(t *testing.T) {
	wantErr := errors.New("prefetch failed")
	ch := make(chan fetchRawBlockResult, 1)
	ch <- fetchRawBlockResult{
		err: wantErr,
	}

	rs := &ResultSet{
		prefetching: true,
		prefetchCh:  ch,
	}

	err := rs.fetchBlock()
	require.ErrorIs(t, err, wantErr)
	require.False(t, rs.prefetching)
	require.Nil(t, rs.prefetchCh)
}

// TestResultSetWaitPrefetchLockedMarksCompleted verifies waitPrefetchLocked drains channel and marks completion.
func TestResultSetWaitPrefetchLockedMarksCompleted(t *testing.T) {
	ch := make(chan fetchRawBlockResult, 1)
	ch <- fetchRawBlockResult{
		completed: true,
	}

	rs := &ResultSet{
		prefetching: true,
		prefetchCh:  ch,
	}

	rs.waitPrefetchLocked()
	require.True(t, rs.completed)
	require.False(t, rs.prefetching)
	require.Nil(t, rs.prefetchCh)
}
