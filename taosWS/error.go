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

package taosWS

import (
	"database/sql/driver"
	"fmt"
)

type BadConnError struct {
	err error
	ctx string
}

func NewBadConnError(err error) *BadConnError {
	return &BadConnError{err: err}
}

func NewBadConnErrorWithCtx(err error, ctx string) *BadConnError {
	return &BadConnError{err: err, ctx: ctx}
}

func (*BadConnError) Unwrap() error {
	return driver.ErrBadConn
}

func (e *BadConnError) Error() string {
	if len(e.ctx) == 0 {
		return e.err.Error()
	}
	return fmt.Sprintf("error %s: context: %s", e.err.Error(), e.ctx)
}
