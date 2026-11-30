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

package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"log/slog"
	"os"

	tLog "github.com/taosdata/driver-go/v3/log"
	_ "github.com/taosdata/driver-go/v3/taosWS"
)

type slogAdapter struct {
	logger *slog.Logger
}

func (a *slogAdapter) Log(level tLog.LogLevel, qid uint64, msg string) {
	a.logger.LogAttrs(
		context.Background(),
		toSlogLevel(level),
		msg,
		slog.String("qid", fmt.Sprintf("0x%x", qid)),
		slog.Int("driver_level", int(level)),
	)
}

func toSlogLevel(level tLog.LogLevel) slog.Level {
	switch level {
	case tLog.LogLevelDebug:
		return slog.LevelDebug
	case tLog.LogLevelInfo:
		return slog.LevelInfo
	case tLog.LogLevelWarn:
		return slog.LevelWarn
	case tLog.LogLevelError:
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func main() {
	// You can override the endpoint with TAOS_WS_DSN.
	dsn := os.Getenv("TAOS_WS_DSN")
	if dsn == "" {
		dsn = "root:taosdata@ws(localhost:6041)/"
	}

	handler := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug})
	logger := slog.New(handler)

	tLog.SetLogger(&slogAdapter{logger: logger})
	tLog.SetLevel(tLog.LogLevelInfo)
	tLog.SetPacketLogging(true)
	tLog.SetMaxPacketLogBytes(512)

	db, err := sql.Open("taosWS", dsn)
	if err != nil {
		log.Fatalf("open taosWS failed, dsn=%s, err=%v", dsn, err)
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		log.Fatalf("ping failed, dsn=%s, err=%v", dsn, err)
	}
	fmt.Println("connected to", dsn)

	if _, err := db.Exec("CREATE DATABASE IF NOT EXISTS example_slog"); err != nil {
		log.Fatalf("create database failed: %v", err)
	}
	if _, err := db.Exec("CREATE STABLE IF NOT EXISTS example_slog.meters (ts TIMESTAMP, current FLOAT) TAGS (location BINARY(64))"); err != nil {
		log.Fatalf("create stable failed: %v", err)
	}
	if _, err := db.Exec("INSERT INTO example_slog.d001 USING example_slog.meters TAGS('beijing') VALUES (NOW, 12.3)"); err != nil {
		log.Fatalf("insert failed: %v", err)
	}

	var cnt int64
	if err := db.QueryRow("SELECT COUNT(*) FROM example_slog.meters").Scan(&cnt); err != nil {
		log.Fatalf("query count failed: %v", err)
	}
	fmt.Printf("row count in example_slog.meters: %d\n", cnt)
}
