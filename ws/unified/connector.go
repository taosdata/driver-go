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

// Connector builds and connects unified clients from normalized config input.
type Connector struct {
	cfg         Config
	defaultPath string
}

// NewConnector creates a Connector from Config.
func NewConnector(cfg *Config, defaultPath string) (*Connector, error) {
	if cfg == nil {
		return nil, ErrNilConfig
	}
	copyCfg := *cfg
	copyCfg.Endpoints = append([]string(nil), cfg.Endpoints...)
	if err := copyCfg.Normalize(defaultPath); err != nil {
		return nil, err
	}
	return &Connector{
		cfg:         copyCfg,
		defaultPath: defaultPath,
	}, nil
}

// NewConnectorFromDSN creates a Connector from DSN.
func NewConnectorFromDSN(dsn string, defaultPath string) (*Connector, error) {
	cfg, err := NewConfigFromDSN(dsn, defaultPath)
	if err != nil {
		return nil, err
	}
	return NewConnector(cfg, defaultPath)
}

// Config returns connector config snapshot.
func (c *Connector) Config() Config {
	if c == nil {
		return Config{}
	}
	copyCfg := c.cfg
	copyCfg.Endpoints = append([]string(nil), c.cfg.Endpoints...)
	return copyCfg
}

// Connect creates and connects a unified client.
func (c *Connector) Connect() (*Client, error) {
	if c == nil {
		return nil, ErrNilConfig
	}
	cfg := c.cfg
	cfg.Endpoints = append([]string(nil), c.cfg.Endpoints...)
	client, err := NewClient(&cfg, c.defaultPath)
	if err != nil {
		return nil, err
	}
	if err = client.Connect(); err != nil {
		client.Close()
		return nil, err
	}
	return client, nil
}
