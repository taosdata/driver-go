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
	"errors"
	"testing"

	taosErrors "github.com/taosdata/driver-go/v3/errors"
	"github.com/taosdata/driver-go/v3/ws/unified/proto"
)

func TestBuildFetchRawBlockRequestToBuffer(t *testing.T) {
	var buf bytes.Buffer
	for _, id := range []uint64{0x0102030405060708, 0} {
		want := make([]byte, 26)
		binary.LittleEndian.PutUint64(want, id)
		binary.LittleEndian.PutUint64(want[8:], id+1)
		binary.LittleEndian.PutUint64(want[16:], proto.FetchRawBlockMessage)
		binary.LittleEndian.PutUint16(want[24:], proto.BinaryProtocolVersion1)

		buildFetchRawBlockRequestToBuffer(&buf, id, id+1)
		if !bytes.Equal(buf.Bytes(), want) {
			t.Fatalf("got fetch request %x, want %x", buf.Bytes(), want)
		}
	}
}

func buildFetchRawBlockRespBytes(code uint32, msg string, completed bool, block []byte) []byte {
	msgLen := len(msg)
	resp := make([]byte, 55+msgLen+len(block))
	binary.LittleEndian.PutUint16(resp[16:], proto.BinaryProtocolVersion1)
	binary.LittleEndian.PutUint32(resp[34:], code)
	binary.LittleEndian.PutUint32(resp[38:], uint32(msgLen))
	copy(resp[42:], []byte(msg))
	if completed {
		resp[50+msgLen] = 1
	}
	binary.LittleEndian.PutUint32(resp[51+msgLen:], uint32(len(block)))
	copy(resp[55+msgLen:], block)
	return resp
}

// TestParseFetchRawBlockResponseCompleted verifies the expected behavior for this scenario.
func TestParseFetchRawBlockResponseCompleted(t *testing.T) {
	resp := buildFetchRawBlockRespBytes(0, "", true, nil)
	block, completed, err := parseFetchRawBlockResponse(resp)
	if err != nil {
		t.Fatal(err)
	}
	if !completed {
		t.Fatal("expected completed=true")
	}
	if block != nil {
		t.Fatalf("unexpected block: %v", block)
	}
}

// TestParseFetchRawBlockResponseWithBlock verifies the expected behavior for this scenario.
func TestParseFetchRawBlockResponseWithBlock(t *testing.T) {
	want := []byte{1, 2, 3, 4}
	resp := buildFetchRawBlockRespBytes(0, "", false, want)
	block, completed, err := parseFetchRawBlockResponse(resp)
	if err != nil {
		t.Fatal(err)
	}
	if completed {
		t.Fatal("expected completed=false")
	}
	if string(block) != string(want) {
		t.Fatalf("unexpected block: %v", block)
	}
}

// TestParseFetchRawBlockResponseServerError verifies the expected behavior for this scenario.
func TestParseFetchRawBlockResponseServerError(t *testing.T) {
	resp := buildFetchRawBlockRespBytes(0x2603, "mock error", false, nil)
	_, _, err := parseFetchRawBlockResponse(resp)
	if err == nil {
		t.Fatal("expected error")
	}
	var terr *taosErrors.TaosError
	if !errors.As(err, &terr) {
		t.Fatalf("expected taos error, got %T", err)
	}
}

// TestParseFetchRawBlockResponseInvalid verifies the expected behavior for this scenario.
func TestParseFetchRawBlockResponseInvalid(t *testing.T) {
	_, _, err := parseFetchRawBlockResponse([]byte{1, 2, 3})
	if err == nil {
		t.Fatal("expected invalid response error")
	}
	if !IsErrorType(err, ErrorTypeProtocol) {
		t.Fatalf("expected protocol error, got: %v", err)
	}
}
