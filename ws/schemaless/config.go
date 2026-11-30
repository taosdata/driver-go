// Copyright (c) 2023 TAOS Data, Inc.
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

package schemaless

import (
	"time"
)

// Deprecated: use unified.Config from package ws/unified instead.
type Config struct {
	url                 string
	chanLength          uint
	user                string
	password            string
	db                  string
	totpCode            string
	bearerToken         string
	readTimeout         time.Duration
	writeTimeout        time.Duration
	errorHandler        func(error)
	enableCompression   bool
	autoReconnect       bool
	reconnectIntervalMs int
	reconnectRetryCount int
}

// Deprecated: use unified.Config from package ws/unified instead.
func NewConfig(url string, chanLength uint, opts ...func(*Config)) *Config {
	c := Config{url: url, chanLength: chanLength, reconnectRetryCount: 3, reconnectIntervalMs: 2000}
	for _, opt := range opts {
		opt(&c)
	}

	return &c
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetUser(user string) func(*Config) {
	return func(c *Config) {
		c.user = user
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetPassword(password string) func(*Config) {
	return func(c *Config) {
		c.password = password
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetDb(db string) func(*Config) {
	return func(c *Config) {
		c.db = db
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetReadTimeout(readTimeout time.Duration) func(*Config) {
	return func(c *Config) {
		c.readTimeout = readTimeout
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetWriteTimeout(writeTimeout time.Duration) func(*Config) {
	return func(c *Config) {
		c.writeTimeout = writeTimeout
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetErrorHandler(errorHandler func(error)) func(*Config) {
	return func(c *Config) {
		c.errorHandler = errorHandler
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetEnableCompression(enableCompression bool) func(*Config) {
	return func(c *Config) {
		c.enableCompression = enableCompression
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetAutoReconnect(reconnect bool) func(*Config) {
	return func(c *Config) {
		c.autoReconnect = reconnect
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetReconnectIntervalMs(reconnectIntervalMs int) func(*Config) {
	return func(c *Config) {
		c.reconnectIntervalMs = reconnectIntervalMs
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetReconnectRetryCount(reconnectRetryCount int) func(*Config) {
	return func(c *Config) {
		c.reconnectRetryCount = reconnectRetryCount
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetTOTPCode(totpCode string) func(*Config) {
	return func(c *Config) {
		c.totpCode = totpCode
	}
}

// Deprecated: use unified.Config from package ws/unified instead.
func SetBearerToken(bearerToken string) func(*Config) {
	return func(c *Config) {
		c.bearerToken = bearerToken
	}
}
