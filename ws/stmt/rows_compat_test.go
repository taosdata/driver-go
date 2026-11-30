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

package stmt

import "testing"

func TestRowsColumnTypeLengthFromLegacyMetadata(t *testing.T) {
	rows := NewRows(nil, nil, &UseResultResp{
		FieldsLengths: []int64{8, 16},
	}, nil)

	length, ok := rows.ColumnTypeLength(1)
	if !ok {
		t.Fatal("expected ColumnTypeLength ok=true for valid legacy metadata index")
	}
	if length != 16 {
		t.Fatalf("unexpected length %d", length)
	}

	_, ok = rows.ColumnTypeLength(2)
	if ok {
		t.Fatal("expected ColumnTypeLength ok=false for out-of-range index")
	}
}
