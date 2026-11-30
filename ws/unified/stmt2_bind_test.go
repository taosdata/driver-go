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
	"encoding/binary"
	"testing"

	"github.com/taosdata/driver-go/v3/ws/unified/proto"
)

// TestBuildStmt2BindBinaryRequest verifies the expected behavior for this scenario.
func TestBuildStmt2BindBinaryRequest(t *testing.T) {
	payload := []byte{1, 2, 3}
	req := buildStmt2BindBinaryRequest(11, 22, payload, proto.Stmt2BindAllColumns)
	if len(req) != 33 {
		t.Fatalf("unexpected request length: %d", len(req))
	}
	if binary.LittleEndian.Uint64(req[0:8]) != 11 {
		t.Fatalf("unexpected req id: %d", binary.LittleEndian.Uint64(req[0:8]))
	}
	if binary.LittleEndian.Uint64(req[8:16]) != 22 {
		t.Fatalf("unexpected stmt id: %d", binary.LittleEndian.Uint64(req[8:16]))
	}
	if binary.LittleEndian.Uint64(req[16:24]) != proto.Stmt2BindMessage {
		t.Fatalf("unexpected action: %d", binary.LittleEndian.Uint64(req[16:24]))
	}
	if binary.LittleEndian.Uint16(req[24:26]) != proto.Stmt2BindProtocolVersion1 {
		t.Fatalf("unexpected protocol version: %d", binary.LittleEndian.Uint16(req[24:26]))
	}
	if binary.LittleEndian.Uint32(req[26:30]) != 0xFFFFFFFF {
		t.Fatalf("unexpected col index: %d", binary.LittleEndian.Uint32(req[26:30]))
	}
	if req[30] != 1 || req[31] != 2 || req[32] != 3 {
		t.Fatalf("unexpected payload: %v", req[30:])
	}
}
