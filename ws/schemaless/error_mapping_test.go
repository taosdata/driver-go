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

package schemaless

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/taosdata/driver-go/v3/ws/client"
	"github.com/taosdata/driver-go/v3/ws/unified"
)

func TestMapUnifiedError(t *testing.T) {
	assert.NoError(t, mapUnifiedError(nil))
	assert.Equal(t, SchemalessClosedErr, mapUnifiedError(unified.ErrUnifiedClosed))
	assert.Equal(t, SchemalessClosedErr, mapUnifiedError(client.ClosedError))

	connectTimeoutErr := &unified.Error{
		Type:    unified.ErrorTypeConnectTimeout,
		Message: "connect timeout",
	}
	assert.Equal(t, ConnectTimeoutErr, mapUnifiedError(connectTimeoutErr))

	other := errors.New("other")
	assert.Equal(t, other, mapUnifiedError(other))
}
