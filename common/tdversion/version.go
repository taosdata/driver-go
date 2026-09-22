// Copyright (c) 2025 TAOS Data, Inc.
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

package tdversion

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/taosdata/driver-go/v3/errors"
)

var MinimumVersion = &Version{3, 3, 6, 0}

type Version [4]int

func NewVersion(v string) (*Version, error) {
	parts := strings.Split(v, ".")
	if len(parts) < 4 {
		return nil, &UnknownVersionError{Version: v}
	}
	var ver Version
	for i := 0; i < 4; i++ {
		verPart, err := strconv.Atoi(parts[i])
		if err != nil {
			return nil, &UnknownVersionError{Version: v}
		}
		ver[i] = verPart
	}
	return &ver, nil
}

func (v *Version) LessThan(other *Version) bool {
	for i := 0; i < 4; i++ {
		if v[i] != other[i] {
			return v[i] < other[i]
		}
	}
	return false
}

func (v *Version) String() string {
	return fmt.Sprintf("%d.%d.%d.%d", v[0], v[1], v[2], v[3])
}

type VersionMismatchError struct {
	CurrentVersion string
	MinimumVersion string
}

func (e *VersionMismatchError) Error() string {
	return fmt.Sprintf("Version mismatch. The minimum required TDengine version is %s.", e.MinimumVersion)
}

type UnknownVersionError struct {
	Version string
}

func (e *UnknownVersionError) Error() string {
	return fmt.Sprintf("Unknown TDengine version: %s.", e.Version)
}

func ParseVersion(v string) (*Version, error) {
	ver, err := NewVersion(v)
	if err != nil {
		return nil, &UnknownVersionError{Version: v}
	}
	return ver, nil
}

func CheckVersionCompatibility(ver string) error {
	currentVersion, err := ParseVersion(ver)
	if err != nil {
		return err
	}
	if currentVersion.LessThan(MinimumVersion) {
		return &VersionMismatchError{
			CurrentVersion: currentVersion.String(),
			MinimumVersion: MinimumVersion.String(),
		}
	}
	return nil
}

var versionReq = []byte(`{"action": "version"}`)

type VersionResp struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Action  string `json:"action"`
	Timing  int    `json:"timing"`
	Version string `json:"version"`
}

type WebSocketConn interface {
	WriteMessage(messageType int, data []byte) error
	ReadMessage() (messageType int, p []byte, err error)
}

func WSCheckVersion(conn WebSocketConn) error {
	if err := conn.WriteMessage(websocket.TextMessage, versionReq); err != nil {
		return err
	}
	mt, msg, err := conn.ReadMessage()
	if err != nil {
		return err
	}
	if mt != websocket.TextMessage {
		return fmt.Errorf("get version: response got wrong message type %d, message:%s", mt, msg)
	}
	var resp VersionResp
	if err = json.Unmarshal(msg, &resp); err != nil {
		return fmt.Errorf("get version: unmarshal json error, err:%s, message:%s", err, msg)
	}
	if resp.Code != 0 {
		return errors.NewError(resp.Code, resp.Message)
	}
	if resp.Action != "version" {
		return errors.NewError(-1, fmt.Sprintf("unexpected action: "+resp.Action))
	}
	return CheckVersionCompatibility(resp.Version)
}
