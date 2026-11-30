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
	"database/sql"
	"fmt"
	"io"
	"io/ioutil"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRESTTransportIdleConnTimeout(t *testing.T) {
	const dsn = "user:passwd@http(localhost:6041)/dbname"
	tests := []struct {
		name  string
		query string
		want  time.Duration
	}{
		{name: "default", want: 90 * time.Second},
		{name: "configured", query: "?idleConnTimeout=300s", want: 300 * time.Second},
		{name: "invalid duration", query: "?idleConnTimeout=abc"},
		{name: "zero duration", query: "?idleConnTimeout=0s"},
		{name: "negative duration", query: "?idleConnTimeout=-1s"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conn, err := (TDengineDriver{}).Open(dsn + test.query)
			if test.want == 0 {
				if err == nil {
					_ = conn.Close()
					t.Fatal("expected invalid idleConnTimeout to be rejected")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := conn.Close(); err != nil {
					t.Errorf("close REST connection: %v", err)
				}
			}()
			transport := conn.(*taosConn).client.Transport.(*http.Transport)
			if transport.IdleConnTimeout != test.want {
				t.Fatalf("IdleConnTimeout = %v, want %v", transport.IdleConnTimeout, test.want)
			}
		})
	}
}

func TestRESTPoolCloseReleasesIdleTCP(t *testing.T) {
	idle := make(chan struct{}, 1)
	closed := make(chan struct{}, 1)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = ioutil.ReadAll(request.Body)
		_, _ = io.WriteString(writer, `{"code":0,"column_meta":[["affected_rows","INT",4]],"data":[[1]],"rows":1}`)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateIdle:
			idle <- struct{}{}
		case http.StateClosed:
			closed <- struct{}{}
		}
	}
	server.Start()
	defer server.Close()

	dsn := fmt.Sprintf("user:passwd@http(%s)/dbname?idleConnTimeout=300s", strings.TrimPrefix(server.URL, "http://"))
	pool, err := sql.Open("taosRestful", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pool.Close() }()
	if _, err = pool.Exec("insert into samples values (now, 1)"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-idle:
	case <-time.After(2 * time.Second):
		t.Fatal("TCP connection did not become idle")
	}
	if err = pool.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("SQL pool close did not close the idle TCP connection")
	}
}
