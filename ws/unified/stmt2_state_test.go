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
	"fmt"
	"testing"

	"github.com/taosdata/driver-go/v3/common/param"
	commonstmt "github.com/taosdata/driver-go/v3/common/stmt"
)

// TestStmtCompatStateSetTableNameOverrideBeforeAddBatch verifies the expected behavior for this scenario.
func TestStmtCompatStateSetTableNameOverrideBeforeAddBatch(t *testing.T) {
	state := newStmtCompatState()
	state.setTableName("tb1")
	state.setTableName("tb2")
	state.bindParams([]*param.Param{param.NewParam(1).AddInt(1)}, param.NewColumnType(1).AddInt())
	if err := state.addBatch(true); err != nil {
		t.Fatalf("unexpected add batch error: %v", err)
	}

	data := state.bindData(true)
	if len(data) != 1 {
		t.Fatalf("expect 1 batch, got %d", len(data))
	}
	if data[0].TableName != "tb2" {
		t.Fatalf("expect overwritten table name, got %s", data[0].TableName)
	}
}

// TestStmtCompatStateBindParamsOverwriteBeforeAddBatch verifies the expected behavior for this scenario.
func TestStmtCompatStateBindParamsOverwriteBeforeAddBatch(t *testing.T) {
	state := newStmtCompatState()
	first := []*param.Param{param.NewParam(1).AddInt(1)}
	second := []*param.Param{param.NewParam(1).AddInt(2)}
	state.bindParams(first, param.NewColumnType(1).AddInt())
	state.bindParams(second, param.NewColumnType(1).AddInt())
	if err := state.addBatch(true); err != nil {
		t.Fatalf("unexpected add batch error: %v", err)
	}

	data := state.bindData(true)
	if len(data) != 1 {
		t.Fatalf("expect 1 batch, got %d", len(data))
	}
	if len(data[0].Cols) != 1 {
		t.Fatalf("expect 1 param col, got %d", len(data[0].Cols))
	}
	if got, ok := data[0].Cols[0][0].(int32); !ok || got != int32(2) {
		t.Fatalf("expect last bind params to win, got %v", data[0].Cols[0][0])
	}
}

// TestStmtCompatStateAddBatchResetsCurrent verifies the expected behavior for this scenario.
func TestStmtCompatStateAddBatchResetsCurrent(t *testing.T) {
	state := newStmtCompatState()
	state.setTableName("tb")
	state.setTags(param.NewParam(1).AddNchar("tag"), param.NewColumnType(1).AddNchar(16))
	state.bindParams([]*param.Param{param.NewParam(1).AddInt(3)}, param.NewColumnType(1).AddInt())
	if err := state.addBatch(true); err != nil {
		t.Fatalf("unexpected add batch error: %v", err)
	}

	if state.Current.TableName != "" {
		t.Fatalf("expect empty current table name, got %s", state.Current.TableName)
	}
	if state.Current.Tags != nil {
		t.Fatal("expect current tags reset")
	}
	if state.Current.Params != nil {
		t.Fatal("expect current params reset")
	}
}

// TestStmtCompatStateResetClearsBatches verifies the expected behavior for this scenario.
func TestStmtCompatStateResetClearsBatches(t *testing.T) {
	state := newStmtCompatState()
	err := state.setRawBindData([]*commonstmt.TaosStmt2BindData{
		{
			TableName: "tb",
			Cols:      [][]driver.Value{{int32(1)}},
		},
	}, true)
	if err != nil {
		t.Fatalf("unexpected set raw bind data error: %v", err)
	}
	state.reset()

	if len(state.bindData(true)) != 0 {
		t.Fatalf("expect no batches after reset, got %d", len(state.bindData(true)))
	}
	if state.Current.TableName != "" {
		t.Fatalf("expect empty current table name, got %s", state.Current.TableName)
	}
}

// TestStmtCompatStateMergeSameTable verifies the expected behavior for this scenario.
func TestStmtCompatStateMergeSameTable(t *testing.T) {
	state := newStmtCompatState()
	err := state.setRawBindData([]*commonstmt.TaosStmt2BindData{
		{
			TableName: "tb",
			Cols:      [][]driver.Value{{int32(1)}, {int32(10)}},
		},
		{
			TableName: "tb",
			Cols:      [][]driver.Value{{int32(2)}, {int32(20)}},
		},
	}, true)
	if err != nil {
		t.Fatalf("unexpected set raw bind data error: %v", err)
	}
	data := state.bindData(true)
	if len(data) != 1 {
		t.Fatalf("expect merged single table batch, got %d", len(data))
	}
	if len(data[0].Cols) != 2 || len(data[0].Cols[0]) != 2 || len(data[0].Cols[1]) != 2 {
		t.Fatalf("expect merged row count 2, got %+v", data[0].Cols)
	}
}

// TestStmtCompatStateMergeSameTableAcrossSetRawBindDataCalls verifies the expected behavior for this scenario.
func TestStmtCompatStateMergeSameTableAcrossSetRawBindDataCalls(t *testing.T) {
	state := newStmtCompatState()
	err := state.setRawBindData([]*commonstmt.TaosStmt2BindData{
		{
			TableName: "tb",
			Cols:      [][]driver.Value{{int32(1)}, {int32(10)}},
		},
	}, true)
	if err != nil {
		t.Fatalf("unexpected set raw bind data error: %v", err)
	}
	err = state.setRawBindData([]*commonstmt.TaosStmt2BindData{
		{
			TableName: "tb",
			Cols:      [][]driver.Value{{int32(2)}, {int32(20)}},
		},
	}, true)
	if err != nil {
		t.Fatalf("unexpected set raw bind data error: %v", err)
	}
	data := state.bindData(true)
	if len(data) != 1 {
		t.Fatalf("expect merged single table batch, got %d", len(data))
	}
	if len(data[0].Cols) != 2 || len(data[0].Cols[0]) != 2 || len(data[0].Cols[1]) != 2 {
		t.Fatalf("expect merged row count 2, got %+v", data[0].Cols)
	}
}

// TestStmtCompatStateSetRawBindDataInsertErrorDoesNotMutateExistingState verifies atomic behavior.
func TestStmtCompatStateSetRawBindDataInsertErrorDoesNotMutateExistingState(t *testing.T) {
	state := newStmtCompatState()
	err := state.setRawBindData([]*commonstmt.TaosStmt2BindData{
		{
			TableName: "tb",
			Cols:      [][]driver.Value{{int32(1)}, {int32(10)}},
		},
	}, true)
	if err != nil {
		t.Fatalf("unexpected set raw bind data error: %v", err)
	}

	err = state.setRawBindData([]*commonstmt.TaosStmt2BindData{
		{
			TableName: "tb",
			Tags:      []driver.Value{"new tag"},
			Cols:      [][]driver.Value{{int32(2)}},
		},
	}, true)
	if err == nil {
		t.Fatal("expect col count mismatch error")
	}

	err = state.setRawBindData([]*commonstmt.TaosStmt2BindData{
		{TableName: "other", Cols: [][]driver.Value{{int32(3)}, {int32(30)}}},
		{TableName: "tb", Cols: [][]driver.Value{{int32(4)}}},
	}, true)
	if err == nil {
		t.Fatal("expect col count mismatch error in multi-table bind")
	}

	data := state.bindData(true)
	if len(data) != 1 {
		t.Fatalf("expect existing single table batch preserved, got %d", len(data))
	}
	if data[0].Tags != nil {
		t.Fatalf("failed bind changed tags: %v", data[0].Tags)
	}
	if len(data[0].Cols) != 2 {
		t.Fatalf("expect 2 columns preserved, got %d", len(data[0].Cols))
	}
	if len(data[0].Cols[0]) != 1 || len(data[0].Cols[1]) != 1 {
		t.Fatalf("expect 1 row preserved, got %+v", data[0].Cols)
	}
	if got, ok := data[0].Cols[0][0].(int32); !ok || got != int32(1) {
		t.Fatalf("unexpected preserved col0 value: %v", data[0].Cols[0][0])
	}
	if got, ok := data[0].Cols[1][0].(int32); !ok || got != int32(10) {
		t.Fatalf("unexpected preserved col1 value: %v", data[0].Cols[1][0])
	}
}

// TestStmtCompatStateSetRawBindDataQueryRejectsRebindBeforeExec verifies query bind lifecycle.
func TestStmtCompatStateSetRawBindDataQueryRejectsRebindBeforeExec(t *testing.T) {
	state := newStmtCompatState()
	err := state.setRawBindData([]*commonstmt.TaosStmt2BindData{
		{
			Cols: [][]driver.Value{{int32(1)}},
		},
	}, false)
	if err != nil {
		t.Fatalf("unexpected set raw bind data error: %v", err)
	}

	err = state.setRawBindData([]*commonstmt.TaosStmt2BindData{
		{
			Cols: [][]driver.Value{{int32(2)}},
		},
	}, false)
	if err == nil {
		t.Fatal("expect query rebind before exec error")
	}
	if err != ErrStmtQueryRebindBeforeExec {
		t.Fatalf("unexpected query rebind error: %v", err)
	}
	if state.Query == nil || len(state.Query.Cols) != 1 || len(state.Query.Cols[0]) != 1 {
		t.Fatalf("expect first query bind preserved, got %+v", state.Query)
	}
	if got, ok := state.Query.Cols[0][0].(int32); !ok || got != int32(1) {
		t.Fatalf("unexpected preserved query bind value: %v", state.Query.Cols[0][0])
	}

	state.reset()
	err = state.setRawBindData([]*commonstmt.TaosStmt2BindData{
		{
			Cols: [][]driver.Value{{int32(3)}},
		},
	}, false)
	if err != nil {
		t.Fatalf("unexpected set raw bind data after reset error: %v", err)
	}
}

func BenchmarkStmt2BindTables(b *testing.B) {
	for _, n := range []int{1, 16, 128, 512} {
		data := make([]*commonstmt.TaosStmt2BindData, n)
		for i := range data {
			data[i] = &commonstmt.TaosStmt2BindData{
				TableName: fmt.Sprintf("t%d", i),
				Cols:      [][]driver.Value{{int64(1700000000000)}, {int32(i)}},
			}
		}
		b.Run(fmt.Sprintf("one_at_a_time/%d", n), func(b *testing.B) {
			benchmarkStmt2BindTables(b, data, 1)
		})
		if n > 1 {
			b.Run(fmt.Sprintf("all_at_once/%d", n), func(b *testing.B) {
				benchmarkStmt2BindTables(b, data, n)
			})
		}
	}
}

func benchmarkStmt2BindTables(b *testing.B, data []*commonstmt.TaosStmt2BindData, batchSize int) {
	s := &Stmt{
		sql:       "insert into ? values(?,?)",
		isInsert:  true,
		needTable: true,
		colCount:  2,
		state:     newStmtCompatState(),
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < len(data); j += batchSize {
			if err := s.Bind(data[j : j+batchSize]); err != nil {
				b.Fatal(err)
			}
		}
		s.cleanExecLocked()
	}
}
