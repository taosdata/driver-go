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
	"database/sql/driver"
	"testing"
	"time"

	"github.com/taosdata/driver-go/v3/common"
	"github.com/taosdata/driver-go/v3/common/param"
	"github.com/taosdata/driver-go/v3/types"
)

// TestNormalizeStmt2Value verifies the expected behavior for this scenario.
func TestNormalizeStmt2Value(t *testing.T) {
	now := time.Unix(1711111111, 123456789)
	testCases := []struct {
		name      string
		value     driver.Value
		queryMode bool
		expect    driver.Value
	}{
		{name: "taos bool", value: types.TaosBool(true), expect: true},
		{name: "taos int", value: types.TaosInt(7), expect: int32(7)},
		{name: "taos binary", value: types.TaosBinary([]byte("b")), expect: []byte("b")},
		{name: "taos nchar", value: types.TaosNchar("n"), expect: "n"},
		{name: "taos decimal", value: types.TaosDecimal("1.2300"), expect: "1.2300"},
		{name: "builtin int64", value: int64(9), expect: int64(9)},
		{
			name:   "taos timestamp insert mode",
			value:  types.TaosTimestamp{T: now, Precision: common.PrecisionMicroSecond},
			expect: common.TimeToTimestamp(now, common.PrecisionMicroSecond),
		},
		{
			name:      "taos timestamp query mode",
			value:     types.TaosTimestamp{T: now, Precision: common.PrecisionNanoSecond},
			queryMode: true,
			expect:    now.Format(time.RFC3339Nano),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeStmt2Value(tc.value, tc.queryMode)
			if err != nil {
				t.Fatal(err)
			}
			switch expect := tc.expect.(type) {
			case []byte:
				actual, ok := got.([]byte)
				if !ok || string(actual) != string(expect) {
					t.Fatalf("expect %v, got %v", expect, got)
				}
			default:
				if got != tc.expect {
					t.Fatalf("expect %v, got %v", tc.expect, got)
				}
			}
		})
	}
}

// TestNormalizeStmt2ValueUnsupportedType verifies the expected behavior for this scenario.
func TestNormalizeStmt2ValueUnsupportedType(t *testing.T) {
	_, err := normalizeStmt2Value(struct{}{}, false)
	if err == nil {
		t.Fatal("expect unsupported type error")
	}
}

// TestNormalizeStmt2Columns verifies the expected behavior for this scenario.
func TestNormalizeStmt2Columns(t *testing.T) {
	now := time.Unix(1711111111, 0)
	columns := []*param.Param{
		param.NewParam(2).AddInt(1).AddInt(2),
		param.NewParam(2).AddTimestamp(now, common.PrecisionMilliSecond).AddNull(),
	}
	normalized, err := normalizeStmt2Columns(columns, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(normalized) != 2 {
		t.Fatalf("expect 2 columns, got %d", len(normalized))
	}
	if normalized[0][0] != int32(1) || normalized[0][1] != int32(2) {
		t.Fatalf("unexpected int column: %+v", normalized[0])
	}
	expectTS := common.TimeToTimestamp(now, common.PrecisionMilliSecond)
	if normalized[1][0] != expectTS || normalized[1][1] != nil {
		t.Fatalf("unexpected timestamp column: %+v", normalized[1])
	}
}
