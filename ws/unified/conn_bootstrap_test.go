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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/taosdata/driver-go/v3/ws/client"
	"github.com/taosdata/driver-go/v3/ws/unified/proto"
)

// TestDefaultBootstrapSendsTimezone verifies the expected behavior for this scenario.
func TestDefaultBootstrapSendsTimezone(t *testing.T) {
	tzCh := make(chan string, 1)
	errCh := make(chan error, 1)

	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := queryLifecycleUpgrader.Upgrade(w, r, nil)
		if err != nil {
			errCh <- err
			return
		}
		defer func() {
			_ = conn.Close()
		}()

		for {
			_, msg, readErr := conn.ReadMessage()
			if readErr != nil {
				errCh <- readErr
				return
			}
			text := string(msg)
			if isVersionActionText(text) {
				if writeErr := writeVersionResponse(conn); writeErr != nil {
					errCh <- writeErr
					return
				}
				continue
			}
			var action client.WSAction
			if err = json.Unmarshal(msg, &action); err != nil {
				errCh <- err
				return
			}
			if strings.ToLower(action.Action) != "conn" {
				continue
			}
			var req proto.WSConnectReq
			if err = json.Unmarshal(action.Args, &req); err != nil {
				errCh <- err
				return
			}
			tzCh <- req.TZ
			err = conn.WriteMessage(websocket.TextMessage, []byte(`{"code":0,"message":"","action":"conn","req_id":0}`))
			if err != nil {
				errCh <- err
			}
			return
		}
	}))
	defer s.Close()

	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)

	cfg := NewConfig([]string{wsEndpointFromHTTP(s.URL)})
	cfg.User = "root"
	cfg.Passwd = "taosdata"
	cfg.Timezone = loc

	c, err := NewClient(cfg, "/ws")
	require.NoError(t, err)
	defer c.Close()

	require.NoError(t, c.Connect())

	select {
	case tz := <-tzCh:
		assert.Equal(t, "Asia/Shanghai", tz)
	case err = <-errCh:
		t.Fatalf("bootstrap server failed: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for bootstrap request")
	}
}

func TestDefaultBootstrapAdapterHARequestsInstancesOnlyOnce(t *testing.T) {
	withFreshClusterRegistry(t)
	listInstancesCh := make(chan bool, 2)
	errCh := make(chan error, 2)

	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := queryLifecycleUpgrader.Upgrade(w, r, nil)
		if err != nil {
			errCh <- err
			return
		}
		defer func() {
			_ = conn.Close()
		}()

		for {
			_, msg, readErr := conn.ReadMessage()
			if readErr != nil {
				errCh <- readErr
				return
			}
			if isVersionActionText(string(msg)) {
				if writeErr := writeVersionResponse(conn); writeErr != nil {
					errCh <- writeErr
					return
				}
				continue
			}
			var action client.WSAction
			if err = json.Unmarshal(msg, &action); err != nil {
				errCh <- err
				return
			}
			if strings.ToLower(action.Action) != "conn" {
				continue
			}
			var req proto.WSConnectReq
			if err = json.Unmarshal(action.Args, &req); err != nil {
				errCh <- err
				return
			}
			listInstancesCh <- req.ListInstances
			err = conn.WriteMessage(websocket.TextMessage, []byte(`{"code":0,"message":"","action":"conn","req_id":0,"list_instances":["peer:6041"]}`))
			if err != nil {
				errCh <- err
			}
			return
		}
	}))
	defer s.Close()

	cfg := NewConfig([]string{wsEndpointFromHTTP(s.URL)})
	cfg.User = "root"
	cfg.Passwd = "taosdata"
	cfg.AdapterHA = true
	cfg.ReadTimeout = time.Second
	cfg.WriteTimeout = time.Second

	c, err := NewClient(cfg, "/ws")
	require.NoError(t, err)
	defer c.Close()

	require.NoError(t, c.Connect())
	select {
	case got := <-listInstancesCh:
		assert.True(t, got, "first successful connect should request list_instances")
	case err = <-errCh:
		t.Fatalf("bootstrap server failed: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for first bootstrap request")
	}
	require.Len(t, c.failover.endpointsCopy(), 2)

	require.NoError(t, c.reconnectWithBootstrap(c.defaultBootstrap, nil))
	select {
	case got := <-listInstancesCh:
		assert.False(t, got, "reconnect should not request list_instances")
	case err = <-errCh:
		t.Fatalf("bootstrap server failed: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for second bootstrap request")
	}
}

// TestClientPingSendsPingFrame verifies the expected behavior for this scenario.
func TestClientPingSendsPingFrame(t *testing.T) {
	var pingSeen uint32

	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := queryLifecycleUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() {
			_ = conn.Close()
		}()
		conn.SetPingHandler(func(string) error {
			atomic.StoreUint32(&pingSeen, 1)
			return nil
		})

		for {
			mt, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			switch {
			case mt == websocket.TextMessage && json.Valid(msg):
				if isVersionActionText(string(msg)) {
					if err = writeVersionResponse(conn); err != nil {
						return
					}
					continue
				}
				if err = conn.WriteMessage(websocket.TextMessage, []byte(`{"code":0,"message":"","action":"conn","req_id":0}`)); err != nil {
					return
				}
			}
		}
	}))
	defer s.Close()

	cfg := NewConfig([]string{wsEndpointFromHTTP(s.URL)})
	cfg.User = "root"
	cfg.Passwd = "taosdata"
	cfg.ReadTimeout = time.Second
	cfg.WriteTimeout = time.Second

	c, err := NewClient(cfg, "/ws")
	require.NoError(t, err)
	defer c.Close()

	require.NoError(t, c.Connect())
	require.NoError(t, c.Ping())
	require.Eventually(t, func() bool {
		return atomic.LoadUint32(&pingSeen) == 1
	}, time.Second, 10*time.Millisecond)
}

// TestClientPingAfterClose verifies the expected behavior for this scenario.
func TestClientPingAfterClose(t *testing.T) {
	cfg := NewConfig([]string{"ws://127.0.0.1:6041/ws"})
	c, err := NewClient(cfg, "/ws")
	require.NoError(t, err)

	c.Close()
	err = c.Ping()
	require.ErrorIs(t, err, ErrUnifiedClosed)
}
