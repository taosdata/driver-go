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
	"bytes"
	"context"
	"strings"
	"time"

	"github.com/taosdata/driver-go/v3/common"
	tLog "github.com/taosdata/driver-go/v3/log"
	"github.com/taosdata/driver-go/v3/ws/client"
)

var errNilEnvelope = &Error{
	Type:    ErrorTypeInvalidState,
	Message: "nil envelope",
}

// sendEnvelopeWithRuntime sends one request on a specific runtime and waits for one routed response.
// It returns whether the websocket write has been acknowledged and the runtime generation used.
// Timeout only bounds local waiting for a routed response. It does not cancel an in-flight
// websocket write already queued in the runtime send path.
func (c *Client) sendEnvelopeWithRuntime(runtime *client.Client, reqID uint64, envelope *client.Envelope, timeout time.Duration, timeoutErr error) ([]byte, bool, uint64, error) {
	return c.sendEnvelopeWithRuntimeWithSummaryFunc(runtime, reqID, envelope, timeout, timeoutErr, nil)
}

func (c *Client) sendEnvelopeWithRuntimeWithSummaryFunc(runtime *client.Client, reqID uint64, envelope *client.Envelope, timeout time.Duration, timeoutErr error, requestSummaryFunc func() string) ([]byte, bool, uint64, error) {
	return c.sendEnvelopeWithContext(context.Background(), runtime, reqID, envelope, timeout, timeoutErr, requestSummaryFunc)
}

// Only SQL requests use a cancelable context. Cancellation can return before
// the write acknowledgment, so the caller must not recycle the envelope then.
func (c *Client) sendEnvelopeWithContext(ctx context.Context, runtime *client.Client, reqID uint64, envelope *client.Envelope, timeout time.Duration, timeoutErr error, requestSummaryFunc func() string) ([]byte, bool, uint64, error) {
	if runtime == nil {
		return nil, false, 0, wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
	}
	if timeout <= 0 {
		timeout = c.config.ReadTimeout
	}
	if timeout <= 0 {
		timeout = common.DefaultMessageTimeout
	}
	if timeoutErr == nil {
		timeoutErr = ErrQueryMessageTimeout
	}

	respChan := make(chan []byte, 1)
	pendingReq := &pendingRequest{
		reqID:   reqID,
		channel: respChan,
	}
	var runtimeGen uint64

	// Fast path: first atomic snapshot read is an early reject optimization so
	// stale runtimes can fail without contending on pendingLock.
	// We re-check snapshot again after pendingLock is held to close the TOCTOU
	// window before registering pendingReq.
	if snapshot, ok := c.loadRuntimeSnapshotAtomic(); ok {
		if snapshot.runtime != runtime {
			return nil, false, 0, wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
		}
		runtimeGen = snapshot.generation

		c.pendingLock.Lock()
		currentSnapshot, currentOK := c.loadRuntimeSnapshotAtomic()
		if !currentOK || currentSnapshot.runtime != runtime || currentSnapshot.generation != runtimeGen {
			c.pendingLock.Unlock()
			return nil, false, 0, wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
		}
		err := c.registerPendingLocked(pendingReq)
		c.pendingLock.Unlock()
		if err != nil {
			return nil, false, runtimeGen, err
		}
	} else {
		// Compatibility fallback for tests that create zero-value Client literals.
		// Keep c.lock -> pendingLock order with swapRuntime.
		c.lock.RLock()
		c.pendingLock.Lock()
		if c.runtime != runtime {
			c.pendingLock.Unlock()
			c.lock.RUnlock()
			return nil, false, 0, wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
		}
		runtimeGen = c.runtimeGen
		err := c.registerPendingLocked(pendingReq)
		c.pendingLock.Unlock()
		c.lock.RUnlock()
		if err != nil {
			return nil, false, runtimeGen, err
		}
	}

	discardReply := false
	defer func() {
		if discardReply {
			// Keep routing a canceled query's reply so we can release a late
			// result handle without closing a shared connection.
			go c.discardQueryResponse(runtime, runtimeGen, pendingReq, timeout)
			return
		}
		_ = c.removePendingRequest(reqID, pendingReq)
	}()

	if shouldLogPacketInfo() {
		payload := envelope.Msg.Bytes()
		tLog.Infof(reqID, "sending %s packet, size: %d bytes, content: %s", packetTypeName(envelope.Type), len(payload), packetContentForLog(envelope.Type, payload))
	}

	err := runtime.SendContext(ctx, envelope)
	if err != nil {
		if ctx.Err() != nil {
			return nil, false, runtimeGen, ctx.Err()
		}
		return nil, false, runtimeGen, wrapRequestErrorWithSummaryFunc(err, requestSummaryFunc)
	}

	select {
	case err = <-envelope.ErrorChan:
		if err != nil {
			return nil, false, runtimeGen, wrapRequestErrorWithSummaryFunc(err, requestSummaryFunc)
		}
	case <-ctx.Done():
		discardReply = true
		return nil, false, runtimeGen, ctx.Err()
	}

	readCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	select {
	case <-ctx.Done():
		discardReply = true
		return nil, true, runtimeGen, ctx.Err()
	case resp := <-respChan:
		if resp == nil {
			// nil means connection was lost during runtime swap
			return nil, true, runtimeGen, wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
		}
		return resp, true, runtimeGen, nil
	case <-runtime.Done():
		// Prefer an already-routed response over disconnect if both race.
		select {
		case resp := <-respChan:
			if resp == nil {
				return nil, true, runtimeGen, wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
			}
			return resp, true, runtimeGen, nil
		default:
		}
		return nil, true, runtimeGen, wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
	case <-readCtx.Done():
		// Prefer an already-routed response over timeout if both race.
		// A timeout here means caller stop-waiting, not guaranteed server-side cancellation.
		select {
		case resp := <-respChan:
			if resp == nil {
				return nil, true, runtimeGen, wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
			}
			return resp, true, runtimeGen, nil
		default:
		}
		return nil, true, runtimeGen, wrapRequestErrorWithSummaryFunc(timeoutErr, requestSummaryFunc)
	}
}

func (c *Client) registerPendingLocked(req *pendingRequest) error {
	if c.pendingRequests == nil {
		c.pendingRequests = make(map[uint64]*pendingRequest)
	}
	// A canceled query can still have a response in flight. Reusing its
	// request ID would route that response to the wrong caller.
	if c.pendingRequests[req.reqID] != nil {
		return &Error{Type: ErrorTypeInvalidState, Message: "request ID already in use"}
	}
	c.pendingRequests[req.reqID] = req
	return nil
}

func (c *Client) discardQueryResponse(runtime *client.Client, runtimeGen uint64, req *pendingRequest, timeout time.Duration) {
	defer c.removePendingRequest(req.reqID, req)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case data := <-req.channel:
		if data == nil {
			return
		}
		if resp, err := parseExecQueryResponse(data); err == nil {
			c.closeUnusedResult(runtime, runtimeGen, resp)
		}
	case <-runtime.Done():
	case <-timer.C:
	}
}

// sendEnvelopeNoResponse sends one request on a specific runtime and only waits for write-ack.
func (c *Client) sendEnvelopeNoResponse(runtime *client.Client, envelope *client.Envelope) error {
	return c.sendEnvelopeNoResponseWithSummaryFunc(runtime, envelope, nil)
}

func (c *Client) sendEnvelopeNoResponseWithSummary(runtime *client.Client, envelope *client.Envelope, requestSummary string) error {
	return c.sendEnvelopeNoResponseWithSummaryFunc(runtime, envelope, fixedSummaryFunc(requestSummary))
}

func (c *Client) sendEnvelopeNoResponseWithSummaryFunc(runtime *client.Client, envelope *client.Envelope, requestSummaryFunc func() string) error {
	if runtime == nil {
		return wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
	}
	if envelope == nil {
		return errNilEnvelope
	}

	if snapshot, ok := c.loadRuntimeSnapshotAtomic(); ok {
		if snapshot.runtime != runtime {
			return wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
		}
	} else {
		c.lock.RLock()
		runtimeMatched := c.runtime == runtime
		c.lock.RUnlock()
		if !runtimeMatched {
			return wrapRequestErrorWithSummaryFunc(client.ClosedError, requestSummaryFunc)
		}
	}

	reqID := uint64(0)
	if shouldLogPacketInfo() {
		payload := envelope.Msg.Bytes()
		tLog.Infof(reqID, "sending %s packet without response, size: %d bytes, content: %s", packetTypeName(envelope.Type), len(payload), packetContentForLog(envelope.Type, payload))
	}

	if err := runtime.Send(envelope); err != nil {
		return wrapRequestErrorWithSummaryFunc(err, requestSummaryFunc)
	}
	err := wrapRequestErrorWithSummaryFunc(<-envelope.ErrorChan, requestSummaryFunc)
	if err == nil && shouldLogPacketInfo() {
		tLog.Infof(reqID, "packet sent without response, type: %s", packetTypeName(envelope.Type))
	}
	return err
}

func wrapRequestError(err error, requestSummary string) error {
	return wrapRequestErrorWithSummaryFunc(err, fixedSummaryFunc(requestSummary))
}

func wrapRequestErrorWithSummaryFunc(err error, requestSummaryFunc func() string) error {
	if err == nil {
		return nil
	}
	if requestSummaryFunc == nil {
		return err
	}
	requestSummary := strings.TrimSpace(requestSummaryFunc())
	if requestSummary == "" {
		return err
	}
	return attachRequestSummary(err, requestSummary)
}

func fixedSummaryFunc(summary string) func() string {
	if strings.TrimSpace(summary) == "" {
		return nil
	}
	return func() string {
		return summary
	}
}

func writeUint64(buffer *bytes.Buffer, v uint64) {
	buffer.WriteByte(byte(v))
	buffer.WriteByte(byte(v >> 8))
	buffer.WriteByte(byte(v >> 16))
	buffer.WriteByte(byte(v >> 24))
	buffer.WriteByte(byte(v >> 32))
	buffer.WriteByte(byte(v >> 40))
	buffer.WriteByte(byte(v >> 48))
	buffer.WriteByte(byte(v >> 56))
}

func writeUint32(buffer *bytes.Buffer, v uint32) {
	buffer.WriteByte(byte(v))
	buffer.WriteByte(byte(v >> 8))
	buffer.WriteByte(byte(v >> 16))
	buffer.WriteByte(byte(v >> 24))
}

func writeUint16(buffer *bytes.Buffer, v uint16) {
	buffer.WriteByte(byte(v))
	buffer.WriteByte(byte(v >> 8))
}
