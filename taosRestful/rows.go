// Copyright (c) 2022 TAOS Data, Inc.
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

package taosRestful

import (
	"database/sql/driver"
	"io"
	"reflect"

	"github.com/taosdata/driver-go/v3/common"
)

type rows struct {
	result   *common.TDEngineRestfulResp
	rowIndex int
}

func (rs *rows) ColumnTypePrecisionScale(index int) (precision, scale int64, ok bool) {
	if rs.result.ColTypes[index] == common.TSDB_DATA_TYPE_DECIMAL || rs.result.ColTypes[index] == common.TSDB_DATA_TYPE_DECIMAL64 {
		return rs.result.Precisions[index], rs.result.Scales[index], true
	}
	return 0, 0, false
}

func (rs *rows) Columns() []string {
	return rs.result.ColNames
}

func (rs *rows) ColumnTypeDatabaseTypeName(i int) string {
	return common.GetTypeName(rs.result.ColTypes[i])
}

func (rs *rows) ColumnTypeLength(i int) (length int64, ok bool) {
	return rs.result.ColLength[i], ok
}

func (rs *rows) ColumnTypeScanType(i int) reflect.Type {
	t, exist := common.ColumnTypeMap[rs.result.ColTypes[i]]
	if !exist {
		return common.UnknownType
	}
	return t
}

func (rs *rows) Close() error {
	return nil
}

func (rs *rows) Next(dest []driver.Value) error {
	if rs.rowIndex >= len(rs.result.Data) {
		return io.EOF
	}
	copy(dest, rs.result.Data[rs.rowIndex])
	rs.rowIndex += 1
	return nil
}
