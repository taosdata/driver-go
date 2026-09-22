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
	"github.com/gorilla/websocket"
	tLog "github.com/taosdata/driver-go/v3/log"
	"github.com/taosdata/driver-go/v3/ws/client"
)

func packetTypeName(messageType int) string {
	switch messageType {
	case websocket.TextMessage:
		return "text"
	case websocket.BinaryMessage:
		return "binary"
	default:
		return "unknown"
	}
}

func packetContentForLog(messageType int, payload []byte) string {
	maxBytes := tLog.GetMaxPacketLogBytes()
	if messageType == websocket.TextMessage {
		sanitized := sanitizeTextPacketForLog(payload)
		return tLog.TruncateText(sanitized, maxBytes)
	}
	return tLog.HexPreview(payload, maxBytes)
}

func sanitizeTextPacketForLog(payload []byte) string {
	if len(payload) == 0 {
		return ""
	}
	var decoded interface{}
	if err := client.JsonI.Unmarshal(payload, &decoded); err == nil {
		redactValueForLog(decoded)
		if sanitized, marshalErr := client.JsonI.Marshal(decoded); marshalErr == nil {
			return string(sanitized)
		}
	}
	return sanitizeFreeTextForLog(string(payload))
}

func sanitizeEndpointForLog(raw string) string {
	if sanitized, ok := redactURLStringForLog(raw); ok {
		return sanitized
	}
	return sanitizeFreeTextForLog(raw)
}

func shouldLogPacketInfo() bool {
	return tLog.IsPacketLoggingEnabled() && tLog.IsInfoEnabled()
}

func shouldLogPacketWarn() bool {
	return tLog.IsPacketLoggingEnabled() && isLogLevelEnabled(tLog.LogLevelWarn)
}

func isLogLevelEnabled(level tLog.LogLevel) bool {
	return int32(level) >= int32(tLog.GetLevel())
}
