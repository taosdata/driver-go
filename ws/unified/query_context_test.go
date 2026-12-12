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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"github.com/taosdata/driver-go/v3/ws/client"
	"github.com/taosdata/driver-go/v3/ws/unified/proto"
)

func TestQueryContextAlreadyCanceled(t *testing.T) {
	c, rt, _ := newClientWithRuntimeForRequestPathTest(t)
	defer c.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.QueryContext(ctx, 1, "select 1")
	require.ErrorIs(t, err, context.Canceled)
	_, err = c.ExecContext(ctx, 2, "insert into t values(now, 1)")
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, pendingRequestExistsForTest(c, 1))
	require.False(t, pendingRequestExistsForTest(c, 2))
	// The single slot must still be free. This runtime has no write pump.
	probe, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	require.NoError(t, rt.SendContext(probe, &client.Envelope{}))
}

func TestQueryContextDeadlineDuringWrite(t *testing.T) {
	c, _, _ := newClientWithRuntimeForRequestPathTest(t)
	defer c.Close()
	// With no write pump the first write cannot be acknowledged and the
	// next request must wait for space in the queue.
	for _, id := range []int64{1, 2} {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		done := make(chan error, 1)
		go func(id int64) {
			_, err := c.ExecContext(ctx, id, "insert into t values(now, 1)")
			done <- err
		}(id)
		select {
		case err := <-done:
			cancel()
			require.ErrorIs(t, err, context.DeadlineExceeded)
		case <-time.After(time.Second):
			cancel()
			t.Fatal("deadline did not interrupt the write")
		}
	}
	require.False(t, pendingRequestExistsForTest(c, 2))
	require.Eventually(t, func() bool {
		return !pendingRequestExistsForTest(c, 1)
	}, time.Second, time.Millisecond)
}

func TestQueryContextReadTimeout(t *testing.T) {
	c, rt, _ := newClientWithRuntimeForRequestPathTest(t)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	envelope := newAckedEnvelopeForRequestPathTest()
	defer client.GlobalEnvelopePool.Put(envelope)
	_, acked, _, err := c.sendEnvelopeWithContext(ctx, rt, 1, envelope, 10*time.Millisecond, ErrQueryMessageTimeout, nil)
	require.True(t, acked)
	require.ErrorIs(t, err, ErrQueryMessageTimeout)
	require.NoError(t, ctx.Err())
	require.False(t, pendingRequestExistsForTest(c, 1))
}

func TestQueryContextCancelDuringReconnect(t *testing.T) {
	c, rt, _ := newClientWithRuntimeForRequestPathTest(t)
	defer c.Close()
	c.config.AutoReconnect = true
	// Simulate another request already reconnecting the client.
	c.reconnecting = true
	c.reconnectDone = make(chan struct{})
	defer close(c.reconnectDone)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	attempts := 0
	_, _, _, err := c.sendWithReconnect(ctx, rt, func(*client.Client) ([]byte, bool, uint64, error) {
		attempts++
		return nil, false, 0, client.ClosedError
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, attempts)
}

func TestQueryContextLateResult(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	freed := make(chan uint64, 1)
	var connections int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := queryLifecycleUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		atomic.AddInt32(&connections, 1)
		for {
			mt, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			switch {
			case mt == websocket.TextMessage && isVersionActionText(string(msg)):
				_ = writeVersionResponse(conn)
			case mt == websocket.TextMessage && strings.Contains(string(msg), `"action":"conn"`):
				_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"code":0,"action":"conn","req_id":0}`))
			case mt == websocket.BinaryMessage && binaryAction(msg) == proto.BinaryQueryMessage:
				switch binaryReqID(msg) {
				case 1:
					cancel()
				case 2:
					// Only release the first reply once the connection is reused.
					_ = writeMockQueryResponse(conn, 1, 101, false)
					_ = writeMockQueryResponse(conn, 2, 0, true)
				}
			case mt == websocket.TextMessage:
				var free struct {
					Action string                `json:"action"`
					Args   proto.WSFreeResultReq `json:"args"`
				}
				if json.Unmarshal(msg, &free) == nil && free.Action == proto.WSFreeResult {
					freed <- free.Args.ID
					return
				}
			}
		}
	}))
	defer server.Close()
	cfg := NewConfig([]string{wsEndpointFromHTTP(server.URL)})
	cfg.AutoReconnect = true
	cfg.ReadTimeout = 2 * time.Second
	c, err := NewClient(cfg, "/ws")
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Connect())

	_, err = c.QueryContext(ctx, 1, "select 1")
	require.ErrorIs(t, err, context.Canceled)
	_, err = c.Query(1, "select 2")
	require.Error(t, err, "must not overwrite an outstanding request ID")
	n, err := c.Exec(2, "insert into t values(now, 1)")
	require.NoError(t, err)
	require.Equal(t, 1, n)
	select {
	case id := <-freed:
		require.Equal(t, uint64(101), id)
	case <-time.After(time.Second):
		t.Fatal("late result was not released")
	}
	require.Equal(t, int32(1), atomic.LoadInt32(&connections))
	require.False(t, pendingRequestExistsForTest(c, 1))
}
