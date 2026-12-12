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
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/gorilla/websocket"
	"github.com/taosdata/driver-go/v3/common"
	taosErrors "github.com/taosdata/driver-go/v3/errors"
	wsClient "github.com/taosdata/driver-go/v3/ws/client"
	"github.com/taosdata/driver-go/v3/ws/unified"
)

//revive:disable
var (
	NotQueryError = errors.New("sql is an update statement not a query statement")
	// Deprecated: kept for backward compatibility with legacy taosWS callers.
	ReadTimeoutError = errors.New("read timeout")
)

//revive:enable

type taosConn struct {
	unifiedClient *unified.Client
	cfg           *Config
	closed        uint32
	closeOnce     sync.Once
}

func newTaosConnWithClient(cfg *Config, unifiedClient *unified.Client) *taosConn {
	return &taosConn{
		unifiedClient: unifiedClient,
		cfg:           cfg,
	}
}

func (tc *taosConn) Begin() (driver.Tx, error) {
	return nil, &taosErrors.TaosError{Code: 0xffff, ErrStr: "websocket does not support transaction"}
}

func (tc *taosConn) Close() (err error) {
	tc.closeOnce.Do(func() {
		atomic.StoreUint32(&tc.closed, 1)
		if tc.unifiedClient != nil {
			tc.unifiedClient.Close()
		}
	})
	return nil
}

func (tc *taosConn) isClosed() bool {
	return atomic.LoadUint32(&tc.closed) != 0
}

func (tc *taosConn) Prepare(query string) (driver.Stmt, error) {
	return tc.PrepareContext(context.Background(), query)
}

func getReqID(ctx context.Context) (int64, error) {
	reqID, err := common.GetReqIDFromCtx(ctx)
	if err != nil {
		return 0, err
	}
	if reqID == 0 {
		return common.GetReqID(), nil
	}
	return reqID, nil
}

func (tc *taosConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if tc.isClosed() {
		return nil, driver.ErrBadConn
	}
	if tc.unifiedClient == nil {
		return nil, driver.ErrBadConn
	}
	reqID, err := getReqID(ctx)
	if err != nil {
		return nil, err
	}
	stmtHandle, err := tc.unifiedClient.InitStmt(reqID)
	if err != nil {
		return nil, mapUnifiedConnError(err)
	}
	err = stmtHandle.Prepare(reqID, query)
	if err != nil {
		_ = stmtHandle.Close(reqID)
		return nil, mapUnifiedConnError(err)
	}
	isInsert, err := stmtHandle.IsInsert()
	if err != nil {
		_ = stmtHandle.Close(reqID)
		return nil, mapUnifiedConnError(err)
	}
	stmt := &Stmt{
		conn:       tc,
		stmtHandle: stmtHandle,
		isInsert:   isInsert,
	}
	return stmt, nil
}

func (tc *taosConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (result driver.Result, err error) {
	return tc.execCtx(ctx, query, args)
}

func (tc *taosConn) execCtx(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if tc.isClosed() || tc.unifiedClient == nil {
		return nil, driver.ErrBadConn
	}
	reqID, err := getReqID(ctx)
	if err != nil {
		return nil, err
	}
	if len(args) != 0 {
		if !tc.cfg.InterpolateParams {
			return nil, driver.ErrSkip
		}
		prepared, iErr := common.InterpolateParams(query, args)
		if iErr != nil {
			return nil, iErr
		}
		query = prepared
	}
	affected, err := tc.unifiedClient.ExecContext(ctx, reqID, query)
	if err != nil {
		return nil, mapUnifiedConnError(err)
	}
	return driver.RowsAffected(affected), nil
}

func (tc *taosConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (rows driver.Rows, err error) {
	return tc.queryCtx(ctx, query, args)
}

func (tc *taosConn) queryCtx(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if tc.isClosed() || tc.unifiedClient == nil {
		return nil, driver.ErrBadConn
	}
	reqID, err := getReqID(ctx)
	if err != nil {
		return nil, err
	}
	if len(args) != 0 {
		if !tc.cfg.InterpolateParams {
			return nil, driver.ErrSkip
		}
		prepared, iErr := common.InterpolateParams(query, args)
		if iErr != nil {
			return nil, iErr
		}
		query = prepared
	}
	rs, err := tc.unifiedClient.QueryContext(ctx, reqID, query)
	if err != nil {
		return nil, mapUnifiedConnError(err)
	}
	if rs == nil {
		return nil, NotQueryError
	}
	return newRowsFromUnified(rs), nil
}

func (tc *taosConn) Ping(ctx context.Context) (err error) {
	_ = ctx
	if tc.isClosed() {
		return driver.ErrBadConn
	}
	if tc.unifiedClient == nil {
		return driver.ErrBadConn
	}
	return mapUnifiedConnError(tc.unifiedClient.Ping())
}

func mapUnifiedConnError(err error) error {
	if err == nil {
		return nil
	}
	var badConnErr *BadConnError
	if errors.As(err, &badConnErr) {
		return err
	}
	if errors.Is(err, driver.ErrBadConn) {
		return err
	}
	if errors.Is(err, wsClient.ClosedError) ||
		errors.Is(err, io.ErrClosedPipe) ||
		isNetClosedError(err) ||
		isNetOrWebsocketError(err) ||
		unified.IsConnectionRelatedError(err) ||
		unified.IsConnectionDisconnectedError(err) ||
		unified.IsReconnectFailedError(err) {
		return NewBadConnError(err)
	}
	return err
}

func isNetOrWebsocketError(err error) bool {
	var opError *net.OpError
	var closeError *websocket.CloseError
	return errors.As(err, &opError) || errors.As(err, &closeError)
}

func isNetClosedError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "use of closed network connection") ||
		strings.Contains(msg, "closed network connection")
}
