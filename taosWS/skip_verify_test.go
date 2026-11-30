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

package taosWS

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/taosdata/driver-go/v3/ws/unified/proto"
)

var skipVerifySQLUpgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
}

func skipVerifyBinaryAction(msg []byte) uint64 {
	if len(msg) < 24 {
		return 0
	}
	return binary.LittleEndian.Uint64(msg[16:24])
}

func skipVerifyBinaryReqID(msg []byte) uint64 {
	if len(msg) < 8 {
		return 0
	}
	return binary.LittleEndian.Uint64(msg[0:8])
}

func skipVerifyIsVersionActionText(text string) bool {
	return strings.Contains(text, `"action":"version"`) || strings.Contains(text, `"action": "version"`)
}

func skipVerifyWssEndpointFromHTTP(serverURL string) string {
	return "wss" + strings.TrimPrefix(serverURL, "https")
}

func TestSkipVerifyAllowsSQLWriteOverWSS(t *testing.T) {
	var queryCount int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := skipVerifySQLUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() {
			_ = conn.Close()
		}()

		_, msg, err := conn.ReadMessage()
		require.NoError(t, err)
		require.True(t, skipVerifyIsVersionActionText(string(msg)), "unexpected version request: %s", string(msg))
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(`{"code":0,"message":"","action":"version","version":"3.3.6.0"}`)))

		_, msg, err = conn.ReadMessage()
		require.NoError(t, err)
		require.Contains(t, string(msg), `"action":"conn"`)
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(`{"code":0,"message":"","action":"conn","req_id":0}`)))

		mt, msg, err := conn.ReadMessage()
		require.NoError(t, err)
		require.Equal(t, websocket.BinaryMessage, mt)
		require.Equal(t, uint64(proto.BinaryQueryMessage), skipVerifyBinaryAction(msg))
		atomic.AddInt32(&queryCount, 1)
		reqID := skipVerifyBinaryReqID(msg)
		resp := fmt.Sprintf(`{"code":0,"message":"","action":"query","req_id":%d,"id":0,"is_update":true,"affected_rows":1}`, reqID)
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(resp)))
	}))
	defer server.Close()

	dsn := fmt.Sprintf("root:taosdata@wss(%s)/?skipVerify=true", strings.TrimPrefix(skipVerifyWssEndpointFromHTTP(server.URL), "wss://"))
	db, err := sql.Open("taosWS", dsn)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = db.ExecContext(ctx, "insert into skip_verify_sql values(now, 1)")
	require.NoError(t, err)
	require.Equal(t, int32(1), atomic.LoadInt32(&queryCount))
}
