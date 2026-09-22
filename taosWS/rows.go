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

package taosWS

import (
	"database/sql/driver"
	"errors"
	"io"
	"reflect"

	"github.com/taosdata/driver-go/v3/ws/unified"
)

type rows struct {
	unifiedResult *unified.ResultSet
}

func newRowsFromUnified(unifiedResult *unified.ResultSet) *rows {
	return &rows{
		unifiedResult: unifiedResult,
	}
}

func (rs *rows) ColumnTypePrecisionScale(index int) (precision, scale int64, ok bool) {
	return rs.unifiedResult.ColumnTypePrecisionScale(index)
}

func (rs *rows) Columns() []string {
	return rs.unifiedResult.Columns()
}

func (rs *rows) ColumnTypeDatabaseTypeName(index int) string {
	return rs.unifiedResult.ColumnTypeDatabaseTypeName(index)
}

func (rs *rows) ColumnTypeLength(index int) (length int64, ok bool) {
	return rs.unifiedResult.ColumnTypeLength(index)
}

func (rs *rows) ColumnTypeScanType(index int) reflect.Type {
	return rs.unifiedResult.ColumnTypeScanType(index)
}

func (rs *rows) Close() error {
	if rs == nil || rs.unifiedResult == nil {
		return nil
	}
	return mapUnifiedConnError(rs.unifiedResult.Close())
}

func (rs *rows) Next(dest []driver.Value) error {
	if rs == nil || rs.unifiedResult == nil {
		return driver.ErrBadConn
	}
	err := rs.unifiedResult.Next(dest)
	if errors.Is(err, io.EOF) {
		return io.EOF
	}
	return mapUnifiedConnError(err)
}
