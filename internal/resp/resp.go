// Package resp implements the Redis serialization protocol (RESP2):
// a streaming command parser, a reply parser (for clients and tests) and a writer.
package resp

import (
	"bufio"
	"errors"
	"io"
	"strconv"
	"strings"
)

// Limits protect the server from hostile or buggy clients.
const (
	maxLine    = 64 << 10 // longest header/inline line
	maxBulkLen = 16 << 20 // largest single argument
	maxArgs    = 1 << 16  // most arguments per command
)

// ProtocolError means the peer sent bytes that are not valid RESP.
type ProtocolError string

func (e ProtocolError) Error() string { return string(e) }

type Kind byte

const (
	Simple  Kind = '+'
	Error   Kind = '-'
	Integer Kind = ':'
	Bulk    Kind = '$'
	Array   Kind = '*'
)

// Value is one RESP value, used for replies.
type Value struct {
	Kind  Kind
	Str   string
	Int   int64
	Null  bool
	Elems []Value
}

var OK = SimpleString("OK")

func SimpleString(s string) Value { return Value{Kind: Simple, Str: s} }
func Int(n int64) Value           { return Value{Kind: Integer, Int: n} }
func BulkString(s string) Value   { return Value{Kind: Bulk, Str: s} }
func NullBulk() Value             { return Value{Kind: Bulk, Null: true} }
func Arr(v ...Value) Value        { return Value{Kind: Array, Elems: v} }

// Err builds an error reply; newlines are stripped because they would break framing.
func Err(s string) Value {
	s = strings.NewReplacer("\r", " ", "\n", " ").Replace(s)
	return Value{Kind: Error, Str: s}
}

// Strings builds an array of bulk strings.
func Strings(ss []string) Value {
	v := Value{Kind: Array, Elems: make([]Value, len(ss))}
	for i, s := range ss {
		v.Elems[i] = BulkString(s)
	}
	return v
}

// String renders a value compactly (handy in tests and logs).
func (v Value) String() string {
	switch v.Kind {
	case Simple:
		return "+" + v.Str
	case Error:
		return "-" + v.Str
	case Integer:
		return ":" + strconv.FormatInt(v.Int, 10)
	case Bulk:
		if v.Null {
			return "nil"
		}
		return strconv.Quote(v.Str)
	case Array:
		if v.Null {
			return "nil"
		}
		parts := make([]string, len(v.Elems))
		for i, e := range v.Elems {
			parts[i] = e.String()
		}
		return "[" + strings.Join(parts, ", ") + "]"
	}
	return "?"
}

// Reader parses RESP from a stream and tracks how many bytes it consumed.
type Reader struct {
	br *bufio.Reader
	n  int64
}

func NewReader(r io.Reader) *Reader { return &Reader{br: bufio.NewReaderSize(r, maxLine)} }

// Buffered reports unread bytes already in memory; the server uses it to batch
// the replies of pipelined commands into one write.
func (r *Reader) Buffered() int { return r.br.Buffered() }

// Offset is the number of bytes consumed so far.
func (r *Reader) Offset() int64 { return r.n }

func (r *Reader) readLine() (string, error) {
	line, err := r.br.ReadSlice('\n')
	r.n += int64(len(line))
	switch {
	case err == nil:
		return strings.TrimRight(string(line), "\r\n"), nil
	case errors.Is(err, bufio.ErrBufferFull):
		return "", ProtocolError("line too long")
	case errors.Is(err, io.EOF) && len(line) > 0:
		return "", io.ErrUnexpectedEOF
	default:
		return "", err
	}
}

func midEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// ReadCommand reads one client command: either a RESP array of bulk strings
// or an "inline" command (a plain text line, as typed into telnet).
// io.EOF means a clean close; io.ErrUnexpectedEOF means the stream ended mid-command.
func (r *Reader) ReadCommand() ([]string, error) {
	for {
		line, err := r.readLine()
		if err != nil {
			return nil, err
		}
		if line == "" {
			continue
		}
		if line[0] != '*' {
			return strings.Fields(line), nil
		}
		n, err := strconv.Atoi(line[1:])
		if err != nil || n > maxArgs {
			return nil, ProtocolError("invalid multibulk length")
		}
		if n <= 0 {
			continue
		}
		args := make([]string, 0, min(n, 16))
		for i := 0; i < n; i++ {
			hdr, err := r.readLine()
			if err != nil {
				return nil, midEOF(err)
			}
			if hdr == "" || hdr[0] != '$' {
				return nil, ProtocolError("expected '$'")
			}
			size, err := strconv.Atoi(hdr[1:])
			if err != nil || size < 0 || size > maxBulkLen {
				return nil, ProtocolError("invalid bulk length")
			}
			buf := make([]byte, size+2)
			if _, err := io.ReadFull(r.br, buf); err != nil {
				return nil, midEOF(err)
			}
			r.n += int64(size + 2)
			if buf[size] != '\r' || buf[size+1] != '\n' {
				return nil, ProtocolError("bulk string not terminated by CRLF")
			}
			args = append(args, string(buf[:size]))
		}
		return args, nil
	}
}

// ReadValue parses one reply value (used by the CLI and tests).
func (r *Reader) ReadValue() (Value, error) {
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	if line == "" {
		return Value{}, ProtocolError("empty reply line")
	}
	body := line[1:]
	switch Kind(line[0]) {
	case Simple:
		return SimpleString(body), nil
	case Error:
		return Value{Kind: Error, Str: body}, nil
	case Integer:
		n, err := strconv.ParseInt(body, 10, 64)
		if err != nil {
			return Value{}, ProtocolError("bad integer reply")
		}
		return Int(n), nil
	case Bulk:
		n, err := strconv.Atoi(body)
		if err != nil || n > maxBulkLen {
			return Value{}, ProtocolError("bad bulk length")
		}
		if n < 0 {
			return NullBulk(), nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r.br, buf); err != nil {
			return Value{}, midEOF(err)
		}
		r.n += int64(n + 2)
		return BulkString(string(buf[:n])), nil
	case Array:
		n, err := strconv.Atoi(body)
		if err != nil || n > maxArgs {
			return Value{}, ProtocolError("bad array length")
		}
		if n < 0 {
			return Value{Kind: Array, Null: true}, nil
		}
		v := Value{Kind: Array, Elems: make([]Value, 0, n)}
		for i := 0; i < n; i++ {
			e, err := r.ReadValue()
			if err != nil {
				return Value{}, midEOF(err)
			}
			v.Elems = append(v.Elems, e)
		}
		return v, nil
	}
	return Value{}, ProtocolError("unknown reply type")
}

// Write encodes v into w. Errors are sticky in bufio.Writer and surface on Flush.
func Write(w *bufio.Writer, v Value) {
	var scratch [24]byte
	switch v.Kind {
	case Simple, Error:
		w.WriteByte(byte(v.Kind))
		w.WriteString(v.Str)
		w.WriteString("\r\n")
	case Integer:
		w.WriteByte(':')
		w.Write(strconv.AppendInt(scratch[:0], v.Int, 10))
		w.WriteString("\r\n")
	case Bulk:
		if v.Null {
			w.WriteString("$-1\r\n")
			return
		}
		w.WriteByte('$')
		w.Write(strconv.AppendInt(scratch[:0], int64(len(v.Str)), 10))
		w.WriteString("\r\n")
		w.WriteString(v.Str)
		w.WriteString("\r\n")
	case Array:
		if v.Null {
			w.WriteString("*-1\r\n")
			return
		}
		w.WriteByte('*')
		w.Write(strconv.AppendInt(scratch[:0], int64(len(v.Elems)), 10))
		w.WriteString("\r\n")
		for _, e := range v.Elems {
			Write(w, e)
		}
	}
}

// EncodeCommand encodes a command as a RESP array of bulk strings
// (the format used on the wire and in the append-only file).
func EncodeCommand(args []string) []byte {
	n := 16
	for _, a := range args {
		n += len(a) + 16
	}
	b := make([]byte, 0, n)
	b = append(b, '*')
	b = strconv.AppendInt(b, int64(len(args)), 10)
	b = append(b, '\r', '\n')
	for _, a := range args {
		b = append(b, '$')
		b = strconv.AppendInt(b, int64(len(a)), 10)
		b = append(b, '\r', '\n')
		b = append(b, a...)
		b = append(b, '\r', '\n')
	}
	return b
}
