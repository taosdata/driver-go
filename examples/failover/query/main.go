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
	"database/sql"
	"fmt"
	"log"
	"time"

	_ "github.com/taosdata/driver-go/v3/taosWS"
)

func main() {
	// Multi-endpoint DSN with auto-reconnect for mid-stream failover.
	taosDSN := "root:taosdata@ws(127.0.0.1:6042,127.0.0.1:6041)/?autoReconnect=true"
	db, err := sql.Open("taosWS", taosDSN)
	if err != nil {
		log.Fatalln("open taosWS failed:", err)
	}
	defer db.Close()

	// Use fully qualified table names (db.table) instead of "USE db",
	// because the database context is lost after reconnection.
	mustExec(db, "create database if not exists example_failover_query")
	mustExec(db, "create table if not exists example_failover_query.meters(ts timestamp, v int)")

	baseTs := time.Now().UTC().UnixNano() / int64(time.Millisecond)
	for i := 0; i < 3; i++ {
		sqlText := fmt.Sprintf("insert into example_failover_query.meters values(%d,%d)", baseTs+int64(i), i+1)
		mustExec(db, sqlText)
	}

	rows, err := db.Query("select ts, v from example_failover_query.meters order by ts desc limit 3")
	if err != nil {
		log.Fatalln("query failed:", err)
	}
	defer rows.Close()

	for rows.Next() {
		var ts time.Time
		var v int32
		if err = rows.Scan(&ts, &v); err != nil {
			log.Fatalln("scan failed:", err)
		}
		fmt.Printf("ts=%s v=%d\n", ts.Format(time.RFC3339Nano), v)
	}
	if err = rows.Err(); err != nil {
		log.Fatalln("rows err:", err)
	}

	fmt.Println("failover query example done")
}

func mustExec(db *sql.DB, sqlText string) {
	if _, err := db.Exec(sqlText); err != nil {
		log.Fatalf("exec failed, sql=%s, err=%v\n", sqlText, err)
	}
}
