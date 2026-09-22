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
	"fmt"
	"testing"
)

// TestUnifiedErrorHelpers verifies the expected behavior for this scenario.
func TestUnifiedErrorHelpers(t *testing.T) {
	if !errors.Is(ErrUnifiedClosed, ErrUnifiedClosed) {
		t.Fatal("ErrUnifiedClosed should match itself")
	}
	if !IsErrorType(ErrUnifiedClosed, ErrorTypeClientClosed) {
		t.Fatal("ErrUnifiedClosed should be client_closed type")
	}
	if !IsConnectionRelatedError(ErrUnifiedClosed) {
		t.Fatal("ErrUnifiedClosed should be connection-related")
	}
	if !IsConnectionDisconnectedError(ErrUnifiedClosed) {
		t.Fatal("ErrUnifiedClosed should indicate disconnected")
	}
	if IsReconnectFailedError(ErrUnifiedClosed) {
		t.Fatal("ErrUnifiedClosed should not be reconnect_failed")
	}

	if !IsReconnectFailedError(ErrUnifiedConnectFailed) {
		t.Fatal("ErrUnifiedConnectFailed should indicate reconnect_failed")
	}
	if ErrorTypeOf(fmt.Errorf("x")) != ErrorTypeUnknown {
		t.Fatal("non unified errors should be unknown type")
	}
}
