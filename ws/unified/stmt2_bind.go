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
	"math"

	commonstmt "github.com/taosdata/driver-go/v3/common/stmt"
	"github.com/taosdata/driver-go/v3/ws/unified/proto"
)

func buildStmt2BindPayload(bindData []*commonstmt.TaosStmt2BindData, isInsert bool, fields []*commonstmt.Stmt2AllField) ([]byte, error) {
	return commonstmt.MarshalStmt2Binary(bindData, isInsert, fields)
}

func buildStmt2BindBinaryRequestToBuffer(buf *bytes.Buffer, reqID uint64, stmtID uint64, bindPayload []byte, colIndex int32) {
	buf.Reset()
	buf.Grow(30 + len(bindPayload))
	writeUint64(buf, reqID)
	writeUint64(buf, stmtID)
	writeUint64(buf, proto.Stmt2BindMessage)
	writeUint16(buf, proto.Stmt2BindProtocolVersion1)
	if colIndex < 0 {
		writeUint32(buf, math.MaxUint32)
	} else {
		writeUint32(buf, uint32(colIndex))
	}
	buf.Write(bindPayload)
}
