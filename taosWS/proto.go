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

import unifiedproto "github.com/taosdata/driver-go/v3/ws/unified/proto"

type RespInterface = unifiedproto.RespInterface

type BaseResp = unifiedproto.BaseResp

type WSConnectReq = unifiedproto.WSConnectReq
type WSConnectResp = unifiedproto.WSConnectResp
type WSQueryReq = unifiedproto.WSQueryReq
type WSQueryResp = unifiedproto.WSQueryResp
type WSFetchReq = unifiedproto.WSFetchReq
type WSFetchResp = unifiedproto.WSFetchResp
type WSFetchBlockReq = unifiedproto.WSFetchBlockReq
type WSFreeResultReq = unifiedproto.WSFreeResultReq
type WSAction = unifiedproto.WSAction

type StmtPrepareRequest = unifiedproto.StmtPrepareRequest
type StmtPrepareResponse = unifiedproto.StmtPrepareResponse
type StmtInitReq = unifiedproto.StmtInitReq
type StmtInitResp = unifiedproto.StmtInitResp
type StmtCloseRequest = unifiedproto.StmtCloseRequest
type StmtCloseResponse = unifiedproto.StmtCloseResponse
type StmtGetColFieldsRequest = unifiedproto.StmtGetColFieldsRequest
type StmtGetColFieldsResponse = unifiedproto.StmtGetColFieldsResponse
type StmtBindResponse = unifiedproto.StmtBindResponse
type StmtAddBatchRequest = unifiedproto.StmtAddBatchRequest
type StmtAddBatchResponse = unifiedproto.StmtAddBatchResponse
type StmtExecRequest = unifiedproto.StmtExecRequest
type StmtExecResponse = unifiedproto.StmtExecResponse
type StmtUseResultRequest = unifiedproto.StmtUseResultRequest
type StmtUseResultResponse = unifiedproto.StmtUseResultResponse

const (
	BindMessage = unifiedproto.BindMessage
)
