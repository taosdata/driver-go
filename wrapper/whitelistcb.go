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

package wrapper

import "C"
import (
	"net"
	"unsafe"

	"github.com/taosdata/driver-go/v3/wrapper/cgo"
)

type WhitelistResult struct {
	ErrCode int32
	IPNets  []*net.IPNet
}

//export WhitelistCallback
func WhitelistCallback(param unsafe.Pointer, code int, taosConnect unsafe.Pointer, numOfWhiteLists int, pWhiteLists unsafe.Pointer) {
	c := (*(*cgo.Handle)(param)).Value().(chan *WhitelistResult)
	if code != 0 {
		c <- &WhitelistResult{ErrCode: int32(code)}
		return
	}
	ips := make([]*net.IPNet, 0, numOfWhiteLists)
	for i := 0; i < numOfWhiteLists; i++ {
		ipNet := make([]byte, 8)
		for j := 0; j < 8; j++ {
			ipNet[j] = *(*byte)(unsafe.Pointer(uintptr(pWhiteLists) + uintptr(i*8) + uintptr(j)))
		}
		ip := net.IP{ipNet[0], ipNet[1], ipNet[2], ipNet[3]}
		ones := int(ipNet[4])
		ipMask := net.CIDRMask(ones, 32)
		ips = append(ips, &net.IPNet{IP: ip, Mask: ipMask})
	}
	c <- &WhitelistResult{IPNets: ips}
}
