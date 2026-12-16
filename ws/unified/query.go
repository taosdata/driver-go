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
	"context"
	"errors"

	"github.com/gorilla/websocket"
	"github.com/taosdata/driver-go/v3/common"
	"github.com/taosdata/driver-go/v3/ws/client"
	"github.com/taosdata/driver-go/v3/ws/unified/proto"
)

type execQueryResponse struct {
	Code         int    `json:"code"`
	Message      string `json:"message"`
	ID           uint64 `json:"id"`
	IsUpdate     bool   `json:"is_update"`
	AffectedRows int    `json:"affected_rows"`
}

func (r *execQueryResponse) GetCode() int {
	if r == nil {
		return 0
	}
	return r.Code
}

func (r *execQueryResponse) GetMessage() string {
	if r == nil {
		return ""
	}
	return r.Message
}

// Exec executes one SQL query and returns affected rows.
func (c *Client) Exec(reqID int64, sql string) (int, error) {
	return c.ExecContext(context.Background(), reqID, sql)
}

// ExecContext executes SQL and returns affected rows. Cancellation stops
// waiting for the response. A write already queued may still take effect.
func (c *Client) ExecContext(ctx context.Context, reqID int64, sql string) (int, error) {
	if reqID == 0 {
		reqID = common.GetReqID()
	}

	respBytes, runtime, runtimeGen, err := c.sendQueryWithReconnect(ctx, uint64(reqID), sql)
	if err != nil {
		return 0, normalizeDisconnectedError(err, "query connection lost")
	}

	resp, err := parseExecQueryResponse(respBytes)
	if err != nil {
		return 0, err
	}

	c.closeUnusedResult(runtime, runtimeGen, resp)
	return resp.AffectedRows, nil
}

func (c *Client) closeUnusedResult(runtime *client.Client, runtimeGen uint64, resp *execQueryResponse) {
	if !resp.IsUpdate && resp.ID != 0 {
		rs := &ResultSet{
			client:     c,
			runtime:    runtime,
			runtimeGen: runtimeGen,
			resultID:   resp.ID,
			timezone:   c.config.Timezone,
		}
		_ = rs.Close()
	}
}

// Query sends one binary query message with reconnect/failover support.
// It returns nil result for update statements.
func (c *Client) Query(reqID int64, sql string) (*ResultSet, error) {
	return c.QueryContext(context.Background(), reqID, sql)
}

// QueryContext sends a query and waits for its initial response. Cancellation
// does not interrupt server execution or fetching from a returned ResultSet.
func (c *Client) QueryContext(ctx context.Context, reqID int64, sql string) (*ResultSet, error) {
	queryResp, runtime, runtimeGen, err := c.queryRaw(ctx, reqID, sql)
	if err != nil {
		return nil, err
	}
	return buildResultSetFromQueryResp(c, runtime, runtimeGen, queryResp), nil
}

func (c *Client) queryRaw(ctx context.Context, reqID int64, sql string) (*proto.WSQueryResp, *client.Client, uint64, error) {
	if reqID == 0 {
		reqID = common.GetReqID()
	}

	respBytes, runtime, runtimeGen, err := c.sendQueryWithReconnect(ctx, uint64(reqID), sql)
	if err != nil {
		return nil, nil, 0, normalizeDisconnectedError(err, "query connection lost")
	}

	var queryResp proto.WSQueryResp
	if err = decodeAndCheckJSONResponseAsProtocol(respBytes, &queryResp, "invalid query response"); err != nil {
		return nil, nil, 0, err
	}
	return &queryResp, runtime, runtimeGen, nil
}

func buildResultSetFromQueryResp(c *Client, runtime *client.Client, runtimeGen uint64, queryResp *proto.WSQueryResp) *ResultSet {
	if c == nil || queryResp == nil || queryResp.IsUpdate {
		return nil
	}
	return &ResultSet{
		client:      c,
		runtime:     runtime,
		runtimeGen:  runtimeGen,
		resultID:    queryResp.ID,
		timezone:    c.config.Timezone,
		fieldsCount: queryResp.FieldsCount,
		// Query response object is request-scoped; transfer slice ownership to avoid per-query copying.
		fieldsNames:     queryResp.FieldsNames,
		fieldsTypes:     queryResp.FieldsTypes,
		fieldsLengths:   queryResp.FieldsLengths,
		fieldsPrecision: queryResp.FieldsPrecisions,
		fieldsScale:     queryResp.FieldsScales,
		precision:       queryResp.Precision,
	}
}

func parseExecQueryResponse(respBytes []byte) (*execQueryResponse, error) {
	var resp execQueryResponse
	if err := decodeAndCheckJSONResponseAsProtocol(respBytes, &resp, "invalid query response"); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) sendQueryWithReconnect(ctx context.Context, reqID uint64, sql string) ([]byte, *client.Client, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, err
	}
	runtime, err := c.runtimeOrError()
	if err != nil {
		return nil, nil, 0, err
	}

	envelope := client.GlobalEnvelopePool.Get()
	defer func() {
		// A canceled caller can return while the write pump still owns the
		// envelope. Let it be collected instead of recycling it too early.
		if ctx.Err() == nil {
			client.GlobalEnvelopePool.Put(envelope)
		}
	}()
	envelope.Type = websocket.BinaryMessage

	send := func(rt *client.Client) ([]byte, bool, uint64, error) {
		buildBinaryQueryRequestToBuffer(envelope.Msg, reqID, sql)
		return c.sendEnvelopeWithContext(ctx, rt, reqID, envelope, c.config.ReadTimeout, ErrQueryMessageTimeout, func() string {
			return buildBinaryQueryRequestSummary(reqID, sql)
		})
	}
	return c.sendWithReconnect(ctx, runtime, send)
}

func buildBinaryQueryRequestToBuffer(buf *bytes.Buffer, reqID uint64, sql string) {
	buf.Reset()
	buf.Grow(30 + len(sql))
	writeUint64(buf, reqID)
	writeUint64(buf, 0)
	writeUint64(buf, proto.BinaryQueryMessage)
	writeUint16(buf, proto.BinaryProtocolVersion1)
	writeUint32(buf, uint32(len(sql)))
	buf.WriteString(sql)
}

func normalizeDisconnectedError(err error, message string) error {
	if err == nil {
		return nil
	}
	if IsConnectionRelatedError(err) {
		return err
	}
	if errors.Is(err, client.ClosedError) || isReconnectableError(err) {
		return &Error{
			Type:                   ErrorTypeClientClosed,
			Message:                message,
			Cause:                  err,
			ConnectionRelated:      true,
			ConnectionDisconnected: true,
		}
	}
	return err
}
