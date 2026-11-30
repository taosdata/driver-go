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
	"testing"

	"github.com/stretchr/testify/require"
	commontmq "github.com/taosdata/driver-go/v3/common/tmq"
	"github.com/taosdata/driver-go/v3/ws/unified/proto"
)

// TestExtractTMQFetchRawPayloadBoundaries verifies short fetch-raw payloads are rejected.
func TestExtractTMQFetchRawPayloadBoundaries(t *testing.T) {
	_, err := extractTMQFetchRawPayload(nil)
	require.Error(t, err)

	_, err = extractTMQFetchRawPayload(make([]byte, tmqFetchRawPayloadOffset))
	require.Error(t, err)

	resp := append(make([]byte, tmqFetchRawPayloadOffset), byte(0x7f))
	payload, err := extractTMQFetchRawPayload(resp)
	require.NoError(t, err)
	require.Equal(t, []byte{0x7f}, payload)
}

// TestBuildTopicPartitionOffsetsLengthMismatch verifies response length mismatch returns error instead of panicking.
func TestBuildTopicPartitionOffsetsLengthMismatch(t *testing.T) {
	topic := "tp"
	partitions := []commontmq.TopicPartition{
		{Topic: &topic, Partition: 1},
	}

	_, err := buildTopicPartitionOffsets(partitions, []int64{10, 11}, proto.TMQActionCommitted)
	require.Error(t, err)

	_, err = buildTopicPartitionOffsets(partitions, nil, proto.TMQActionPosition)
	require.Error(t, err)
}

// TestBuildTopicPartitionOffsets verifies normal offset projection.
func TestBuildTopicPartitionOffsets(t *testing.T) {
	topicA := "tp_a"
	topicB := "tp_b"
	partitions := []commontmq.TopicPartition{
		{Topic: &topicA, Partition: 1},
		{Topic: &topicB, Partition: 2},
	}
	offsets, err := buildTopicPartitionOffsets(partitions, []int64{100, 200}, proto.TMQActionCommitted)
	require.NoError(t, err)
	require.Len(t, offsets, 2)
	require.Equal(t, partitions[0].Topic, offsets[0].Topic)
	require.Equal(t, partitions[0].Partition, offsets[0].Partition)
	require.Equal(t, commontmq.Offset(100), offsets[0].Offset)
	require.Equal(t, partitions[1].Topic, offsets[1].Topic)
	require.Equal(t, partitions[1].Partition, offsets[1].Partition)
	require.Equal(t, commontmq.Offset(200), offsets[1].Offset)
}
