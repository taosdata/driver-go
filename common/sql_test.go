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

package common

import (
	"database/sql/driver"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// @author: xftan
// @date: 2022/1/25 17:47
// @description: test sql interpolate params
func TestInterpolateParams(t *testing.T) {
	type args struct {
		query string
		args  []driver.NamedValue
	}
	tests := []struct {
		name    string
		args    args
		want    string
		wantErr bool
	}{
		{
			name: "all type",
			args: args{
				query: "select * from t1 where " +
					"ts = ? and " +
					"i8 = ? and " +
					"i16 = ? and " +
					"i32 = ? and " +
					"i64 = ? and " +
					"ui8 = ? and " +
					"ui16 = ? and " +
					"ui32 = ? and " +
					"ui64 = ? and " +
					"f32 = ? and " +
					"f64 = ? and " +
					"i = ? and " +
					"u = ? and " +
					"b = ? and " +
					"bs = ? and " +
					"str = ? and " +
					"nil is ?",
				args: []driver.NamedValue{
					{Ordinal: 1, Value: time.Unix(1643068800, 0).UTC()},
					{Ordinal: 2, Value: int8(1)},
					{Ordinal: 3, Value: int16(2)},
					{Ordinal: 4, Value: int32(3)},
					{Ordinal: 5, Value: int64(4)},
					{Ordinal: 6, Value: uint8(1)},
					{Ordinal: 7, Value: uint16(2)},
					{Ordinal: 8, Value: uint32(3)},
					{Ordinal: 9, Value: uint64(4)},
					{Ordinal: 10, Value: float32(5.2)},
					{Ordinal: 11, Value: float64(5.2)},
					{Ordinal: 12, Value: 6},
					{Ordinal: 13, Value: uint(6)},
					{Ordinal: 14, Value: true},
					{Ordinal: 15, Value: []byte("'bytes'")},
					{Ordinal: 16, Value: []byte("'str'")},
					{Ordinal: 17, Value: nil},
				},
			},
			want: "select * from t1 where " +
				"ts = '2022-01-25T00:00:00Z' and " +
				"i8 = 1 and " +
				"i16 = 2 and " +
				"i32 = 3 and " +
				"i64 = 4 and " +
				"ui8 = 1 and " +
				"ui16 = 2 and " +
				"ui32 = 3 and " +
				"ui64 = 4 and " +
				"f32 = 5.200000 and " +
				"f64 = 5.200000 and " +
				"i = 6 and " +
				"u = 6 and " +
				"b = 1 and " +
				"bs = 'bytes' and " +
				"str = 'str' and " +
				"nil is NULL",
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := InterpolateParams(tt.args.query, tt.args.args)
			if (err != nil) != tt.wantErr {
				t.Errorf("InterpolateParams() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("InterpolateParams() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestValueArgsToNamedValueArgs(t *testing.T) {
	tests := []struct {
		name string
		args []driver.Value
		want []driver.NamedValue
	}{
		{
			name: "empty args",
			args: []driver.Value{},
			want: []driver.NamedValue{},
		},
		{
			name: "single arg",
			args: []driver.Value{int64(1)},
			want: []driver.NamedValue{
				{Ordinal: 1, Value: int64(1)},
			},
		},
		{
			name: "multiple args",
			args: []driver.Value{int64(1), "test", nil},
			want: []driver.NamedValue{
				{Ordinal: 1, Value: int64(1)},
				{Ordinal: 2, Value: "test"},
				{Ordinal: 3, Value: nil},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ValueArgsToNamedValueArgs(tt.args); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ValueArgsToNamedValueArgs() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestInterpolateParamsFloat(t *testing.T) {
	tests := []struct {
		name string
		arg  interface{}
		want string
	}{
		{name: "float64 7 decimals", arg: 37.7749295, want: "37.7749295"},
		{name: "float64 negative 7 decimals", arg: -122.4194155, want: "-122.4194155"},
		{name: "float64 small", arg: 1.5e-7, want: "0.00000015"},
		{name: "float64 tiny", arg: 1e-20, want: "0.00000000000000000001"},
		{name: "float64 full precision", arg: 0.7920639524693511, want: "0.7920639524693511"},
		{name: "float64 exact with 6 decimals", arg: 5.2, want: "5.200000"},
		{name: "float64 zero", arg: 0.0, want: "0.000000"},
		{name: "float64 negative zero", arg: math.Copysign(0, -1), want: "-0.000000"},
		{name: "float64 large", arg: 1e15 + 0.25, want: "1000000000000000.250000"},
		{name: "float64 smallest subnormal", arg: math.SmallestNonzeroFloat64, want: "0.000000"},
		{name: "float64 negative smallest subnormal", arg: -math.SmallestNonzeroFloat64, want: "-0.000000"},
		{name: "float64 largest subnormal", arg: math.Nextafter(0x1p-1022, 0), want: "0.000000"},
		{name: "float64 smallest normal", arg: 0x1p-1022, want: "0." + strings.Repeat("0", 307) + "22250738585072014"},
		{name: "float64 negative smallest normal", arg: -0x1p-1022, want: "-0." + strings.Repeat("0", 307) + "22250738585072014"},
		{name: "float32 exact with 6 decimals", arg: float32(5.2), want: "5.200000"},
		{name: "float32 8 decimals", arg: float32(0.12345678), want: "0.12345678"},
		{name: "float32 small", arg: float32(1.5e-7), want: "0.00000015"},
		{name: "float32 7 decimals", arg: float32(37.7749295), want: "37.774929"},
		{name: "float64 NaN", arg: math.NaN(), want: "NaN"},
		{name: "float64 +Inf", arg: math.Inf(1), want: "+Inf"},
		{name: "float64 -Inf", arg: math.Inf(-1), want: "-Inf"},
		{name: "float32 NaN", arg: float32(math.NaN()), want: "NaN"},
		{name: "float32 +Inf", arg: float32(math.Inf(1)), want: "+Inf"},
		{name: "float32 -Inf", arg: float32(math.Inf(-1)), want: "-Inf"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := InterpolateParams("select ?", []driver.NamedValue{{Ordinal: 1, Value: tt.arg}})
			if err != nil {
				t.Fatalf("InterpolateParams() error = %v", err)
			}
			if want := "select " + tt.want; got != want {
				t.Errorf("InterpolateParams() got = %v, want %v", got, want)
			}
		})
	}
}

// TestInterpolateParamsFloatRoundTrip checks that the literal written for a float parameter
// parses back to the same value (with the bit size of the argument) and is a plain decimal.
func TestInterpolateParamsFloatRoundTrip(t *testing.T) {
	r := rand.New(rand.NewSource(66))
	kinds := []struct {
		name    string
		bitSize int
		gen     func() float64
	}{
		{name: "7 decimal coordinates", bitSize: 64, gen: func() float64 {
			v, _ := strconv.ParseFloat(fmt.Sprintf("%.7f", -180+360*r.Float64()), 64)
			return v
		}},
		{name: "doubles in [0,1)", bitSize: 64, gen: r.Float64},
		{name: "1e-9 to 1e-5", bitSize: 64, gen: func() float64 { return math.Pow(10, -9+4*r.Float64()) }},
		{name: "2 decimal readings", bitSize: 64, gen: func() float64 {
			v, _ := strconv.ParseFloat(fmt.Sprintf("%.2f", -50+200*r.Float64()), 64)
			return v
		}},
		{name: "float32 in [0,1)", bitSize: 32, gen: func() float64 { return float64(r.Float32()) }},
	}
	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			wrong := 0
			for i := 0; i < 2000; i++ {
				v := kind.gen()
				var arg interface{} = v
				if kind.bitSize == 32 {
					arg = float32(v)
				}
				got, err := InterpolateParams("?", []driver.NamedValue{{Ordinal: 1, Value: arg}})
				if err != nil {
					t.Fatalf("InterpolateParams() error = %v", err)
				}
				back, err := strconv.ParseFloat(got, kind.bitSize)
				if err != nil || back != v || strings.ContainsAny(got, "eE") {
					if wrong < 3 {
						t.Errorf("InterpolateParams(%v) got = %v, which does not read back as the same value", arg, got)
					}
					wrong++
				}
			}
			if wrong > 0 {
				t.Errorf("%d of 2000 values were written as a different number", wrong)
			}
		})
	}
}
