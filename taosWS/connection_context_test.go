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
	"database/sql/driver"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/taosdata/driver-go/v3/ws/unified"
)

func TestCancelInFlightSQL(t *testing.T) {
	for _, method := range []string{"QueryContext", "ExecContext"} {
		t.Run(method, func(t *testing.T) {
			received := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				taosWSSilentAfterQuery(w, r, received)
			}))
			defer server.Close()
			cfg := unified.NewConfig([]string{"ws" + strings.TrimPrefix(server.URL, "http")})
			cfg.ReadTimeout = 3 * time.Second
			c, err := unified.NewClient(cfg, "/ws")
			require.NoError(t, err)
			defer c.Close()
			require.NoError(t, c.Connect())
			conn := newTaosConnWithClient(cfg, c)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				var callErr error
				if method == "QueryContext" {
					_, callErr = conn.QueryContext(ctx, "select 1", nil)
				} else {
					_, callErr = conn.ExecContext(ctx, "insert into t values(now, 1)", nil)
				}
				done <- callErr
			}()
			select {
			case <-received:
				cancel()
			case <-time.After(time.Second):
				t.Fatal("server did not receive the request")
			}
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
				require.NotErrorIs(t, err, driver.ErrBadConn)
			case <-time.After(time.Second):
				t.Fatal("caller cancellation did not interrupt the response wait")
			}
		})
	}
}
