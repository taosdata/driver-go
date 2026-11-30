// Copyright (c) 2021 TAOS Data, Inc.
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

	_ "github.com/taosdata/driver-go/v3/taosSql"
)

var (
	driverName     = "taosSql"
	user           = "root"
	password       = "taosdata"
	host           = ""
	port           = 6030
	dataSourceName = fmt.Sprintf("%s:%s@/tcp(%s:%d)/%s?interpolateParams=true", user, password, host, port, "log")
	db             *sql.DB
)

func main() {
	var err error
	db, err = sql.Open(driverName, dataSourceName)
	if err != nil {
		log.Fatalf("error on:  sql.open %s", err.Error())
	}
	defer func(db *sql.DB) {
		err := db.Close()
		if err != nil {
			log.Fatalf("close db error:%s", err.Error())
		}
	}(db)
	_, err = db.Exec("create database if not exists bench_test")
	if err != nil {
		log.Fatalf("create database banch_test error %s", err.Error())
	}
	_, err = db.Exec("drop table IF EXISTS bench_test.valgrind")
	if err != nil {
		log.Fatalf("drop table bench_test.valgrind error %s", err.Error())
	}
	_, err = db.Exec("create table  bench_test.valgrind (ts timestamp ,value double)")
	if err != nil {
		log.Fatalf("create table bench_test.valgrind error %s", err.Error())
	}
	insert()
	query()
}

func insert() {
	var err error
	for i := 0; i < 100; i++ {
		_, err = db.Exec(fmt.Sprintf("insert into bench_test.valgrind values ( now + %ds ,123.456)", i))
		if err != nil {
			log.Fatalf("insert data error %s", err)
		}
	}
}

func query() {
	for i := 0; i < 100; i++ {
		rows, err := db.Query("select * from bench_test.test_select")
		if err != nil {
			log.Fatalf("select data error %s", err.Error())
		}
		var t time.Time
		var s float64
		for rows.Next() {
			err := rows.Scan(&t, &s)
			if err != nil {
				log.Fatalf("scan error %s", err.Error())
			}
			if s != 123.456 {
				log.Fatalf("result error expect 123.456 got %f", s)
			}
		}
	}
}
