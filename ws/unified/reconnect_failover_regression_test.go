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

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSwapRuntimeNilDoesNotPanicWhenClosed verifies the expected behavior for this scenario.
func TestSwapRuntimeNilDoesNotPanicWhenClosed(t *testing.T) {
	cfg := NewConfig([]string{"ws://localhost:6041"})
	c, err := NewClient(cfg, "/ws")
	require.NoError(t, err)

	c.Close()

	assert.NotPanics(t, func() {
		oldRuntime, swapErr := c.swapRuntime(nil, 0)
		assert.Nil(t, oldRuntime)
		assert.ErrorIs(t, swapErr, ErrUnifiedClosed)
	})
}

// TestSwapRuntimeNilOnOpenClientReturnsInvalidState verifies the expected behavior for this scenario.
func TestSwapRuntimeNilOnOpenClientReturnsInvalidState(t *testing.T) {
	cfg := NewConfig([]string{"ws://localhost:6041"})
	c, err := NewClient(cfg, "/ws")
	require.NoError(t, err)
	defer c.Close()

	oldRuntime, swapErr := c.swapRuntime(nil, 0)
	assert.Nil(t, oldRuntime)
	assert.ErrorIs(t, swapErr, ErrNilRuntime)
}

// TestIsReconnectableErrorWithWebsocketCloseError verifies the expected behavior for this scenario.
func TestIsReconnectableErrorWithWebsocketCloseError(t *testing.T) {
	wsErr := &websocket.CloseError{
		Code: websocket.CloseAbnormalClosure,
		Text: "connection lost",
	}
	assert.True(t, isReconnectableError(wsErr))
	assert.True(t, isReconnectableError(&Error{Type: ErrorTypeUnknown, Cause: wsErr}))
}

// TestReconnectFailureErrorType verifies the expected behavior for this scenario.
func TestReconnectFailureErrorType(t *testing.T) {
	cfg := NewConfig([]string{"ws://a:1"})
	c, err := NewClient(cfg, "/ws",
		WithDialFunc(func(string) (*websocket.Conn, error) {
			return nil, newInvalidStateErrorf("dial failed")
		}),
	)
	require.NoError(t, err)
	defer c.Close()

	err = c.reconnectWithBootstrap(nil, nil)
	require.Error(t, err)
	assert.True(t, IsReconnectFailedError(err))
	assert.True(t, IsConnectionRelatedError(err))
	assert.Equal(t, ErrorTypeReconnectFailed, ErrorTypeOf(err))
	assert.ErrorIs(t, err, ErrUnifiedConnectFailed)
}
