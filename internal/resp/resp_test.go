package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestReadCommandArray(t *testing.T) {
	r := NewReader(strings.NewReader("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nhello\r\n"))
	args, err := r.ReadCommand()
	if err != nil || strings.Join(args, "|") != "SET|key|hello" {
		t.Fatalf("got %v, %v", args, err)
	}
	if _, err := r.ReadCommand(); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestReadCommandInlineAndBinarySafe(t *testing.T) {
	r := NewReader(strings.NewReader("PING\r\n\r\n*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n"))
	a, _ := r.ReadCommand()
	if len(a) != 1 || a[0] != "PING" {
		t.Fatalf("inline: %v", a)
	}
	a, err := r.ReadCommand() // empty line skipped; bulk contains CRLF inside
	if err != nil || len(a) != 2 || a[1] != "a\r\nb" {
		t.Fatalf("binary safe: %q %v", a, err)
	}
}

func TestProtocolErrors(t *testing.T) {
	for name, in := range map[string]string{
		"bad count":      "*x\r\n",
		"missing dollar": "*1\r\n+OK\r\n",
		"negative bulk":  "*1\r\n$-5\r\n",
		"huge bulk":      "*1\r\n$999999999999\r\n",
		"bad terminator": "*1\r\n$3\r\nabcXY",
		"too many args":  "*99999999\r\n",
	} {
		_, err := NewReader(strings.NewReader(in)).ReadCommand()
		var pe ProtocolError
		if !errors.As(err, &pe) {
			t.Errorf("%s: want ProtocolError, got %v", name, err)
		}
	}
}

func TestTruncatedCommandIsUnexpectedEOF(t *testing.T) {
	_, err := NewReader(strings.NewReader("*2\r\n$3\r\nGET\r\n$5\r\nab")).ReadCommand()
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v", err)
	}
}

func TestOffsetTracksConsumedBytes(t *testing.T) {
	a := EncodeCommand([]string{"SET", "k", "v"})
	b := EncodeCommand([]string{"DEL", "k"})
	r := NewReader(bytes.NewReader(append(append([]byte{}, a...), b...)))
	r.ReadCommand()
	if r.Offset() != int64(len(a)) {
		t.Fatalf("offset %d want %d", r.Offset(), len(a))
	}
	r.ReadCommand()
	if r.Offset() != int64(len(a)+len(b)) {
		t.Fatalf("offset %d", r.Offset())
	}
}

func TestWriteReadValueRoundTrip(t *testing.T) {
	in := Arr(SimpleString("OK"), Err("ERR x"), Int(-7), BulkString("a\r\nb"), NullBulk(),
		Arr(Int(1), BulkString("")))
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	Write(w, in)
	w.Flush()
	out, err := NewReader(&buf).ReadValue()
	if err != nil || out.String() != in.String() {
		t.Fatalf("got %v (%v), want %v", out, err, in)
	}
}

func TestErrStripsNewlines(t *testing.T) {
	if got := Err("a\r\nb").Str; strings.ContainsAny(got, "\r\n") {
		t.Fatalf("newline leaked: %q", got)
	}
}
