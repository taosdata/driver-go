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
	"net/url"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	tLog "github.com/taosdata/driver-go/v3/log"
)

func TestPacketContentForLogTextJSONRedactsSensitiveValues(t *testing.T) {
	oldMax := tLog.GetMaxPacketLogBytes()
	tLog.SetMaxPacketLogBytes(4096)
	t.Cleanup(func() {
		tLog.SetMaxPacketLogBytes(oldMax)
	})

	payload := []byte(`{"action":"conn","password":"raw-pass","token":"raw-token","url":"ws://127.0.0.1:6041/ws?token=query-token&x=1","nested":{"authorization":"Bearer abc"}}`)
	got := packetContentForLog(websocket.TextMessage, payload)

	require.Contains(t, got, `"password":"***"`)
	require.Contains(t, got, `"token":"***"`)
	require.Contains(t, got, `"authorization":"***"`)
	require.NotContains(t, got, "raw-pass")
	require.NotContains(t, got, "raw-token")
	require.NotContains(t, got, "query-token")
	require.NotContains(t, got, "Bearer abc")
}

func TestPacketContentForLogTextFallbackRedactsFreeText(t *testing.T) {
	oldMax := tLog.GetMaxPacketLogBytes()
	tLog.SetMaxPacketLogBytes(4096)
	t.Cleanup(func() {
		tLog.SetMaxPacketLogBytes(oldMax)
	})

	payload := []byte(`non-json password=raw-pass token:raw-token`)
	got := packetContentForLog(websocket.TextMessage, payload)
	require.Contains(t, got, "password=***")
	require.Contains(t, got, "token:***")
	require.NotContains(t, got, "raw-pass")
	require.NotContains(t, got, "raw-token")
}

func TestSanitizeEndpointForLogRedactsQueryToken(t *testing.T) {
	raw := "ws://127.0.0.1:6041/ws?token=abc123&x=1"
	got := sanitizeEndpointForLog(raw)

	parsed, err := url.Parse(got)
	require.NoError(t, err)
	require.Equal(t, "***", parsed.Query().Get("token"))
	require.Equal(t, "1", parsed.Query().Get("x"))
	require.NotContains(t, got, "abc123")
}

func TestSanitizeEndpointForLogRedactsUserInfoPassword(t *testing.T) {
	raw := "ws://alice:raw-pass@127.0.0.1:6041/ws?x=1"
	got := sanitizeEndpointForLog(raw)

	parsed, err := url.Parse(got)
	require.NoError(t, err)
	require.NotNil(t, parsed.User)
	password, has := parsed.User.Password()
	require.True(t, has)
	require.Equal(t, "***", password)
	require.Equal(t, "alice", parsed.User.Username())
	require.NotContains(t, got, "raw-pass")
}

func TestShouldLogPacketInfoAndWarnRespectsLevel(t *testing.T) {
	oldLevel := tLog.GetLevel()
	oldPacketEnabled := tLog.IsPacketLoggingEnabled()
	t.Cleanup(func() {
		tLog.SetPacketLogging(oldPacketEnabled)
		tLog.SetLevel(oldLevel)
	})

	tLog.SetPacketLogging(true)
	tLog.SetLevel(tLog.LogLevelWarn)
	require.False(t, shouldLogPacketInfo())
	require.True(t, shouldLogPacketWarn())

	tLog.SetLevel(tLog.LogLevelError)
	require.False(t, shouldLogPacketInfo())
	require.False(t, shouldLogPacketWarn())
}
