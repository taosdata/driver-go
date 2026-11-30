// Copyright (c) 2021 TAOS Data, Inc.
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

package af

import (
	"database/sql/driver"
	"io"
	"reflect"
	"time"
	"unsafe"

	"github.com/taosdata/driver-go/v3/af/async"
	"github.com/taosdata/driver-go/v3/af/locker"
	"github.com/taosdata/driver-go/v3/common"
	"github.com/taosdata/driver-go/v3/common/parser"
	"github.com/taosdata/driver-go/v3/errors"
	"github.com/taosdata/driver-go/v3/wrapper"
	"github.com/taosdata/driver-go/v3/wrapper/handler"
)

type rows struct {
	handler     *handler.Handler
	rowsHeader  *wrapper.RowsHeader
	done        bool
	block       unsafe.Pointer
	blockOffset int
	blockSize   int
	result      unsafe.Pointer
	precision   int
	isStmt      bool
	timezone    *time.Location
}

func newRows(handler *handler.Handler, result unsafe.Pointer, rowsHeader *wrapper.RowsHeader, precision int, isStmt bool, timezone *time.Location) *rows {
	rs := &rows{
		handler:    handler,
		rowsHeader: rowsHeader,
		result:     result,
		precision:  precision,
		isStmt:     isStmt,
		timezone:   timezone,
	}
	return rs
}

func (rs *rows) Columns() []string {
	return rs.rowsHeader.ColNames
}

func (rs *rows) ColumnTypeDatabaseTypeName(i int) string {
	return rs.rowsHeader.TypeDatabaseName(i)
}

func (rs *rows) ColumnTypeLength(i int) (length int64, ok bool) {
	return rs.rowsHeader.ColLength[i], true
}

func (rs *rows) ColumnTypeScanType(i int) reflect.Type {
	return rs.rowsHeader.ScanType(i)
}

func (rs *rows) ColumnTypePrecisionScale(i int) (precision, scale int64, ok bool) {
	if rs.rowsHeader.ColTypes[i] == common.TSDB_DATA_TYPE_DECIMAL || rs.rowsHeader.ColTypes[i] == common.TSDB_DATA_TYPE_DECIMAL64 {
		return int64(rs.rowsHeader.Precisions[i]), int64(rs.rowsHeader.Scales[i]), true
	}
	return 0, 0, false
}

func (rs *rows) Close() error {
	rs.freeResult()
	rs.block = nil
	return nil
}

func (rs *rows) Next(dest []driver.Value) error {
	if rs.done {
		return io.EOF
	}

	if rs.result == nil {
		return &errors.TaosError{Code: 0xffff, ErrStr: "result is nil!"}
	}
	if rs.block == nil || rs.blockOffset >= rs.blockSize {
		if err := rs.taosFetchBlock(); err != nil {
			return err
		}
	}
	if rs.blockSize == 0 {
		rs.block = nil
		rs.freeResult()
		return io.EOF
	}
	var err error
	if rs.timezone == nil {
		err = parser.ReadRow(dest, rs.block, rs.blockSize, rs.blockOffset, rs.rowsHeader.ColTypes, rs.precision, rs.rowsHeader.Scales)
	} else {
		err = parser.ReadRowWithTimeFormat(dest, rs.block, rs.blockSize, rs.blockOffset, rs.rowsHeader.ColTypes, rs.precision, rs.rowsHeader.Scales, rs.FormatTime)
	}
	if err != nil {
		return err
	}
	rs.blockOffset++
	return nil
}

func (rs *rows) FormatTime(ts int64, precision int) driver.Value {
	return common.TimestampConvertToTimeWithLocation(ts, precision, rs.timezone)
}

func (rs *rows) taosFetchBlock() error {
	result := rs.asyncFetchRows()
	if result.N == 0 {
		rs.blockSize = 0
		rs.done = true
		return nil
	}
	if result.N < 0 {
		code := wrapper.TaosError(result.Res)
		errStr := wrapper.TaosErrorStr(result.Res)
		return errors.NewError(code, errStr)
	}
	rs.blockSize = result.N
	rs.block = wrapper.TaosGetRawBlock(result.Res)
	rs.blockOffset = 0
	return nil
}

func (rs *rows) asyncFetchRows() *handler.AsyncResult {
	locker.Lock()
	wrapper.TaosFetchRawBlockA(rs.result, rs.handler.Handler)
	locker.Unlock()
	r := <-rs.handler.Caller.FetchResult
	return r
}

func (rs *rows) freeResult() {
	if rs.result != nil {
		if !rs.isStmt {
			locker.Lock()
			wrapper.TaosFreeResult(rs.result)
			locker.Unlock()
		}
		rs.result = nil
	}

	if rs.handler != nil {
		async.PutHandler(rs.handler)
		rs.handler = nil
	}
}
