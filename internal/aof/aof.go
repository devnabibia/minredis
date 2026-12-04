// Package aof implements an append-only file: every write command is appended
// in RESP form and replayed at startup to rebuild the dataset.
package aof

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/devnabibia/minredis/internal/resp"
)

type Policy int

const (
	EverySec Policy = iota // fsync once per second: lose at most ~1s on power loss
	Always                 // fsync before every reply: safest, slowest
	No                     // never fsync, let the OS decide
)

func ParsePolicy(s string) (Policy, error) {
	switch s {
	case "", "everysec":
		return EverySec, nil
	case "always":
		return Always, nil
	case "no":
		return No, nil
	}
	return 0, fmt.Errorf("unknown fsync policy %q (want always|everysec|no)", s)
}

type Log struct {
	mu     sync.Mutex
	path   string
	f      *os.File
	w      *bufio.Writer
	policy Policy
	dirty  bool
	size   int64
	stop   chan struct{}
	done   chan struct{}
}

// Open replays the file at path through apply (creating it if needed), drops a
// torn final command left by a crash, and returns a Log ready for appending.
func Open(path string, policy Policy, apply func(args []string) error) (*Log, error) {
	good, err := replay(path, apply)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	l := &Log{
		path: path, f: f, w: bufio.NewWriterSize(f, 64<<10), policy: policy,
		size: good, stop: make(chan struct{}), done: make(chan struct{}),
	}
	go l.loop()
	return l, nil
}

func replay(path string, apply func([]string) error) (int64, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	r := resp.NewReader(f)
	var good int64
	for {
		args, err := r.ReadCommand()
		if err != nil {
			var pe resp.ProtocolError
			switch {
			case errors.Is(err, io.EOF):
				// clean end
			case errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &pe):
				slog.Warn("AOF has a torn or corrupt tail; truncating", "valid_bytes", good, "err", err)
				if terr := f.Truncate(good); terr != nil {
					return 0, terr
				}
			default:
				return 0, err
			}
			return good, nil
		}
		if len(args) > 0 {
			if err := apply(args); err != nil {
				return 0, fmt.Errorf("aof: at byte %d: %w", good, err)
			}
		}
		good = r.Offset()
	}
}

// Append buffers one command. With the Always policy it is on disk when Append returns.
func (l *Log) Append(args []string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	n, err := l.w.Write(resp.EncodeCommand(args))
	l.size += int64(n)
	if err != nil {
		return err
	}
	l.dirty = true
	if l.policy == Always {
		return l.syncLocked()
	}
	return nil
}

func (l *Log) syncLocked() error {
	if err := l.w.Flush(); err != nil {
		return err
	}
	l.dirty = false
	return l.f.Sync()
}

// loop flushes buffered commands once per second (and fsyncs under EverySec).
func (l *Log) loop() {
	defer close(l.done)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-t.C:
			l.mu.Lock()
			if l.dirty {
				var err error
				if l.policy == No {
					err = l.w.Flush()
					l.dirty = false
				} else {
					err = l.syncLocked()
				}
				if err != nil {
					slog.Error("aof flush failed", "err", err)
				}
			}
			l.mu.Unlock()
		}
	}
}

func (l *Log) Size() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size
}

// Rewrite replaces the log with a minimal one that recreates the current
// dataset. dump must emit one command per call. It blocks writers while it runs
// (real Redis forks a child process instead); the caller must hold the DB lock
// so the snapshot is consistent.
func (l *Log) Rewrite(dump func(emit func(args []string) error) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.syncLocked(); err != nil {
		return err
	}

	tmp := l.path + ".rewrite"
	tf, err := os.Create(tmp)
	if err != nil {
		return err
	}
	tw := bufio.NewWriterSize(tf, 64<<10)
	var size int64
	err = dump(func(args []string) error {
		n, err := tw.Write(resp.EncodeCommand(args))
		size += int64(n)
		return err
	})
	if err == nil {
		err = tw.Flush()
	}
	if err == nil {
		err = tf.Sync()
	}
	tf.Close()
	if err != nil {
		os.Remove(tmp)
		return err
	}

	// Close the old handle before renaming: Windows cannot replace an open file.
	l.f.Close()
	renameErr := os.Rename(tmp, l.path)
	nf, openErr := os.OpenFile(l.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if openErr != nil {
		return fmt.Errorf("aof: reopen after rewrite: %w", openErr)
	}
	l.f = nf
	l.w = bufio.NewWriterSize(nf, 64<<10)
	if renameErr != nil {
		os.Remove(tmp)
		return renameErr // old log is still intact and in use
	}
	l.size = size
	return nil
}

// Close flushes, fsyncs and closes the file.
func (l *Log) Close() error {
	close(l.stop)
	<-l.done
	l.mu.Lock()
	defer l.mu.Unlock()
	err := l.syncLocked()
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	return err
}
