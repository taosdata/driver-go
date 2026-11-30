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

const defaultDSNPath = "/ws"

// DSNDriver opens unified clients/connectors from DSN without requiring defaultPath on each call.
type DSNDriver struct {
	defaultPath string
}

// NewDSNDriver creates a DSNDriver.
// When defaultPath is empty, /ws is used.
func NewDSNDriver(defaultPath string) *DSNDriver {
	if defaultPath == "" {
		defaultPath = defaultDSNPath
	}
	return &DSNDriver{
		defaultPath: defaultPath,
	}
}

// Open parses DSN and returns a connected unified client.
func (d *DSNDriver) Open(dsn string) (*Client, error) {
	connector, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return connector.Connect()
}

// OpenConnector parses DSN and returns a connector.
func (d *DSNDriver) OpenConnector(dsn string) (*Connector, error) {
	defaultPath := defaultDSNPath
	if d != nil {
		if d.defaultPath != "" {
			defaultPath = d.defaultPath
		}
	}
	return NewConnectorFromDSN(dsn, defaultPath)
}

// Open parses DSN with default /ws path and returns a connected unified client.
func Open(dsn string) (*Client, error) {
	return NewDSNDriver(defaultDSNPath).Open(dsn)
}

// OpenConnector parses DSN with default /ws path and returns a connector.
func OpenConnector(dsn string) (*Connector, error) {
	return NewDSNDriver(defaultDSNPath).OpenConnector(dsn)
}
