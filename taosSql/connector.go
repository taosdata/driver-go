// Copyright (c) 2019 TAOS Data, Inc.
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

package taosSql

import (
	"context"
	"database/sql/driver"
	"runtime"
	"sync"

	"github.com/taosdata/driver-go/v3/common"
	"github.com/taosdata/driver-go/v3/errors"
	"github.com/taosdata/driver-go/v3/wrapper"
	"github.com/taosdata/driver-go/v3/wrapper/handler"
	"github.com/taosdata/driver-go/v3/wrapper/thread"
)

type connector struct {
	cfg *Config
}

var once = sync.Once{}

// Connect implements driver.Connector interface.
// Connect returns a connection to the database.
func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	onceInitLock.Do(func() {
		threads := c.cfg.CgoThread
		if threads <= 0 {
			threads = runtime.NumCPU()
		}
		locker = thread.NewLocker(threads)
	})
	onceInitHandlerPool.Do(func() {
		poolSize := c.cfg.CgoAsyncHandlerPoolSize
		if poolSize <= 0 {
			poolSize = 10000
		}
		asyncHandlerPool = handler.NewHandlerPool(poolSize)
	})
	var err error
	tc := newTaosConn(c.cfg)
	if c.cfg.Net == "cfg" && len(c.cfg.ConfigPath) > 0 {
		once.Do(func() {
			locker.Lock()
			code := wrapper.TaosOptions(common.TSDB_OPTION_CONFIGDIR, c.cfg.ConfigPath)
			locker.Unlock()
			if code != 0 {
				err = errors.NewError(code, wrapper.TaosErrorStr(nil))
			}
		})
	}
	if err != nil {
		return nil, err
	}
	// Connect to Server
	if len(tc.cfg.User) == 0 {
		tc.cfg.User = common.DefaultUser
	}
	if len(tc.cfg.Passwd) == 0 {
		tc.cfg.Passwd = common.DefaultPassword
	}
	locker.Lock()
	err = wrapper.TaosSetConfig(tc.cfg.Params)
	locker.Unlock()
	if err != nil {
		return nil, err
	}
	locker.Lock()
	taos, err := wrapper.TaosConnect(tc.cfg.Addr, tc.cfg.User, tc.cfg.Passwd, tc.cfg.DbName, tc.cfg.Port)
	locker.Unlock()
	if err != nil {
		return nil, err
	}
	if tc.timezoneStr != "" {
		code := wrapper.TaosOptionsConnection(taos, common.TSDB_OPTION_CONNECTION_TIMEZONE, &tc.timezoneStr)
		if code != 0 {
			err = errors.NewError(code, wrapper.TaosErrorStr(nil))
			wrapper.TaosClose(taos)
			return nil, err
		}
	}
	tc.taos = taos
	return tc, nil
}

// Driver implements driver.Connector interface.
// Driver returns &TDengineDriver{}.
func (c *connector) Driver() driver.Driver {
	return &TDengineDriver{}
}
