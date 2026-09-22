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

package main

import (
	"fmt"
	"time"

	"github.com/taosdata/driver-go/v3/bench/standard/executor"
	_ "github.com/taosdata/driver-go/v3/taosRestful"
)

func main() {
	test := executor.NewTDTest(executor.DefaultRestfulDriverName, executor.DefaultRestfulDSN)
	{
		test.Clean()
		test.PrepareWrite()
		s := time.Now()
		singleCount := 1000
		test.BenchmarkWriteSingleCommon(singleCount)
		writeSingleCommonCost := time.Since(s)
		fmt.Printf("write single common, count: %d,cost: %d ns,average: %f ns\n", singleCount, writeSingleCommonCost.Nanoseconds(), float64(writeSingleCommonCost.Nanoseconds())/float64(singleCount))

		test.Clean()
		test.PrepareWrite()
		batchCount := 1000
		batch := 100
		s = time.Now()
		test.BenchmarkWriteBatchJson(batchCount, batch)
		writeBatchCost := time.Since(s)
		fmt.Printf("write batch common, count: %d,cost: %d ns,average: %f ns\n", batchCount, writeBatchCost.Nanoseconds(), float64(writeBatchCost.Nanoseconds())/float64(batch*batchCount))
	}

	{
		test.PrepareWrite()
		s := time.Now()
		singleCount := 1000
		test.BenchmarkWriteSingleJson(singleCount)
		writeSingleCommonCost := time.Since(s)
		fmt.Printf("write single json, count: %d,cost: %d ns,average: %f ns\n", singleCount, writeSingleCommonCost.Nanoseconds(), float64(writeSingleCommonCost.Nanoseconds())/float64(singleCount))

		test.Clean()
		test.PrepareWrite()
		batchCount := 1000
		batch := 100
		s = time.Now()
		test.BenchmarkWriteBatchJson(batchCount, batch)
		writeBatchCost := time.Since(s)
		fmt.Printf("write batch json, count: %d,cost: %d ns,average: %f ns\n", batchCount, writeBatchCost.Nanoseconds(), float64(writeBatchCost.Nanoseconds())/float64(batch*batchCount))
	}
}
