// SPDX-License-Identifier: BUSL-1.1
package resp

import (
	"bufio"
	"bytes"
	"strings"
	"testing"
)

func TestEncodeAndReadRESP(t *testing.T) {
	encoded := EncodeCommand("SET", "profiles:42", "hello\x00world", "EX", "60")
	want := "*5\r\n$3\r\nSET\r\n$11\r\nprofiles:42\r\n$11\r\nhello\x00world\r\n$2\r\nEX\r\n$2\r\n60\r\n"
	if string(encoded) != want {
		t.Fatalf("unexpected encoding:\ngot:  %q\nwant: %q", string(encoded), want)
	}

	wire := "+OK\r\n" +
		"-ERR syntax error\r\n" +
		":42\r\n" +
		"$-1\r\n" +
		"_\r\n" +
		"$5\r\nhello\r\n" +
		"*2\r\n:1\r\n$3\r\n999\r\n" +
		"#t\r\n" +
		",3.14\r\n" +
		"%1\r\n$1\r\na\r\n:7\r\n"

	r := bufio.NewReader(bytes.NewBufferString(wire))

	cases := []struct {
		kind Kind
		str  string
		i    int64
	}{
		{KindSimpleString, "OK", 0},
		{KindError, "ERR syntax error", 0},
		{KindInteger, "", 42},
		{KindNull, "", 0},
		{KindNull, "", 0},
		{KindBulkString, "hello", 0},
	}

	for idx, tc := range cases {
		v, err := ReadValue(r)
		if err != nil {
			t.Fatalf("case %d read error: %v", idx, err)
		}
		if v.Kind != tc.kind || v.Str != tc.str || v.Int != tc.i {
			t.Fatalf("case %d mismatch: got %+v want %+v", idx, v, tc)
		}
	}

	arr, err := ReadValue(r)
	if err != nil || arr.Kind != KindArray || len(arr.Array) != 2 || arr.Array[1].Str != "999" {
		t.Fatalf("array read mismatch: %+v, %v", arr, err)
	}
	bv, err := ReadValue(r)
	if err != nil || bv.Kind != KindBool || !bv.Bool {
		t.Fatalf("bool read mismatch: %+v, %v", bv, err)
	}
	dv, err := ReadValue(r)
	if err != nil || dv.Kind != KindDouble || dv.Float != 3.14 {
		t.Fatalf("double read mismatch: %+v, %v", dv, err)
	}
	mv, err := ReadValue(r)
	if err != nil || mv.Kind != KindMap || len(mv.Array) != 2 {
		t.Fatalf("map read mismatch: %+v, %v", mv, err)
	}
}

func TestSplitCommand(t *testing.T) {
	args, err := SplitCommand(`SET "profiles:user 1" "{\"tier\":\"gold\"}\x00" EX 60`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(args) != 5 {
		t.Fatalf("expected 5 args, got %d: %#v", len(args), args)
	}
	if args[1] != "profiles:user 1" {
		t.Fatalf("arg1 mismatch: %q", args[1])
	}
	if args[2] != "{\"tier\":\"gold\"}\x00" {
		t.Fatalf("arg2 mismatch: %q", args[2])
	}

	if _, err := SplitCommand(`SET "unterminated`); err == nil {
		t.Fatal("expected error for unterminated quote")
	}
}

func TestParseRedirect(t *testing.T) {
	kind, host, port, ok := ParseRedirect("MOVED 12182 10.0.0.2:6382")
	if !ok || kind != "MOVED" || host != "10.0.0.2" || port != 6382 {
		t.Fatalf("unexpected MOVED parse: %v %s %s %d", ok, kind, host, port)
	}
	kind, host, port, ok = ParseRedirect("ASK 42 127.0.0.1:6383")
	if !ok || kind != "ASK" || host != "127.0.0.1" || port != 6383 {
		t.Fatalf("unexpected ASK parse: %v %s %s %d", ok, kind, host, port)
	}
	if _, _, _, ok := ParseRedirect("ERR syntax error"); ok {
		t.Fatal("expected non-redirect error to return ok=false")
	}
}

func TestFormatCLI(t *testing.T) {
	v := Value{
		Kind: KindArray,
		Array: []Value{
			{Kind: KindBulkString, Str: "active"},
			{Kind: KindInteger, Int: 59812},
			{Kind: KindBulkString, Str: "11498765432109876543"},
			{Kind: KindInteger, Int: 6},
		},
	}
	out := FormatCLI(v, 0)
	if !strings.Contains(out, `1) "active"`) || !strings.Contains(out, `2) (integer) 59812`) {
		t.Fatalf("unexpected formatted output:\n%s", out)
	}
}
