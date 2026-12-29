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
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/taosdata/driver-go/v3/ws/client"
	"github.com/taosdata/driver-go/v3/ws/unified/proto"
)

func TestBuildStmt2BindBinaryRequestToBuffer(t *testing.T) {
	const reqID, stmtID = 0x0102030405060708, 0x1112131415161718
	var buf bytes.Buffer
	for _, tc := range []struct {
		colIndex int32
		encoded  uint32
		payload  []byte
	}{
		{proto.Stmt2BindAllColumns, math.MaxUint32, []byte{1, 2, 3}},
		{-2, math.MaxUint32, []byte{4}},
		{0, 0, nil},
		{0x01020304, 0x01020304, []byte{0, 0xff}},
	} {
		want := make([]byte, 30+len(tc.payload))
		binary.LittleEndian.PutUint64(want, reqID)
		binary.LittleEndian.PutUint64(want[8:], stmtID)
		binary.LittleEndian.PutUint64(want[16:], proto.Stmt2BindMessage)
		binary.LittleEndian.PutUint16(want[24:], proto.Stmt2BindProtocolVersion1)
		binary.LittleEndian.PutUint32(want[26:], tc.encoded)
		copy(want[30:], tc.payload)

		buildStmt2BindBinaryRequestToBuffer(&buf, reqID, stmtID, tc.payload, tc.colIndex)
		require.Equal(t, want, buf.Bytes(), "colIndex=%d", tc.colIndex)
	}
}

func TestSendStmtBinaryRequestSummary(t *testing.T) {
	// A stale runtime fails before sending and includes the full request metadata.
	c := &Client{}
	_, _, _, err := c.sendStmtBinaryWithRuntime(&client.Client{}, 11, 22, []byte{1, 2, 3}, proto.Stmt2BindAllColumns)
	require.ErrorIs(t, err, client.ClosedError)
	require.Contains(t, err.Error(), "binary_action=stmt2_bind req_id=11 stmt_id=22 version=1 col_index=all payload_len=33")
}
