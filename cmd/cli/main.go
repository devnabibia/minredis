// A tiny redis-cli replacement, so you can talk to minired without installing Redis.
//
//	go run ./cmd/cli                      interactive
//	go run ./cmd/cli SET name alice       one-shot
package main

import (
	"bufio"
	"crypto/tls"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/devnabibia/minredis/internal/resp"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "server address")
	password := flag.String("password", os.Getenv("MINREDIS_PASSWORD"), "server password (or set MINREDIS_PASSWORD)")
	username := flag.String("user", "default", "ACL username")
	useTLS := flag.Bool("tls", false, "use TLS (server certificate must be trusted)")
	flag.Parse()

	var nc net.Conn
	var err error
	if *useTLS {
		nc, err = tls.Dial("tcp", *addr, &tls.Config{MinVersion: tls.VersionTLS12})
	} else {
		nc, err = net.Dial("tcp", *addr)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot connect:", err)
		os.Exit(1)
	}
	defer nc.Close()
	r := resp.NewReader(nc)
	if *password != "" {
		if _, err := nc.Write(resp.EncodeCommand([]string{"AUTH", *username, *password})); err != nil {
			fmt.Fprintln(os.Stderr, "authentication write failed:", err)
			os.Exit(1)
		}
		v, err := r.ReadValue()
		if err != nil {
			fmt.Fprintln(os.Stderr, "authentication failed:", err)
			os.Exit(1)
		}
		if v.Kind == resp.Error {
			fmt.Fprintln(os.Stderr, "authentication failed:", v.Str)
			os.Exit(1)
		}
	}

	do := func(args []string) bool {
		if _, err := nc.Write(resp.EncodeCommand(args)); err != nil {
			fmt.Println("write failed:", err)
			return false
		}
		// SUBSCRIBE replies with one message per channel, then streams messages forever.
		expect := 1
		if strings.EqualFold(args[0], "subscribe") {
			expect = len(args) - 1
		}
		for i := 0; i < expect; i++ {
			v, err := r.ReadValue()
			if err != nil {
				fmt.Println("read failed:", err)
				return false
			}
			fmt.Println(format(v, ""))
		}
		if strings.EqualFold(args[0], "subscribe") {
			fmt.Println("(listening for messages, Ctrl+C to quit)")
			for {
				v, err := r.ReadValue()
				if err != nil {
					return false
				}
				fmt.Println(format(v, ""))
			}
		}
		return !strings.EqualFold(args[0], "quit")
	}

	if flag.NArg() > 0 {
		do(flag.Args())
		return
	}

	in := bufio.NewScanner(os.Stdin)
	for {
		fmt.Printf("%s> ", *addr)
		if !in.Scan() {
			return
		}
		args, err := splitArgs(in.Text())
		if err != nil {
			fmt.Println("(error)", err)
			continue
		}
		if len(args) == 0 {
			continue
		}
		if !do(args) {
			return
		}
	}
}

// splitArgs splits a line on spaces, honouring "double" and 'single' quotes.
func splitArgs(line string) ([]string, error) {
	var args []string
	var cur strings.Builder
	var quote rune
	started := false
	for _, ch := range line {
		switch {
		case quote != 0:
			if ch == quote {
				quote = 0
			} else {
				cur.WriteRune(ch)
			}
		case ch == '"' || ch == '\'':
			quote, started = ch, true
		case ch == ' ' || ch == '\t':
			if started {
				args = append(args, cur.String())
				cur.Reset()
				started = false
			}
		default:
			cur.WriteRune(ch)
			started = true
		}
	}
	if quote != 0 {
		return nil, fmt.Errorf("unbalanced quotes")
	}
	if started {
		args = append(args, cur.String())
	}
	return args, nil
}

func format(v resp.Value, indent string) string {
	switch v.Kind {
	case resp.Simple:
		return v.Str
	case resp.Error:
		return "(error) " + v.Str
	case resp.Integer:
		return "(integer) " + strconv.FormatInt(v.Int, 10)
	case resp.Bulk:
		if v.Null {
			return "(nil)"
		}
		return strconv.Quote(v.Str)
	case resp.Array:
		if v.Null || len(v.Elems) == 0 {
			return "(empty array)"
		}
		var b strings.Builder
		for i, e := range v.Elems {
			if i > 0 {
				b.WriteString("\n" + indent)
			}
			prefix := fmt.Sprintf("%d) ", i+1)
			b.WriteString(prefix + format(e, indent+strings.Repeat(" ", len(prefix))))
		}
		return b.String()
	}
	return "?"
}
