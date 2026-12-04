package server

import (
	"sync"

	"github.com/devnabibia/minredis/internal/resp"
)

// hub routes PUBLISH messages to subscribed connections.
type hub struct {
	mu    sync.RWMutex
	chans map[string]map[*conn]struct{}
}

func newHub() *hub { return &hub{chans: map[string]map[*conn]struct{}{}} }

func (h *hub) subscribe(ch string, c *conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.chans[ch] == nil {
		h.chans[ch] = map[*conn]struct{}{}
	}
	h.chans[ch][c] = struct{}{}
}

func (h *hub) unsubscribe(ch string, c *conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.chans[ch], c)
	if len(h.chans[ch]) == 0 {
		delete(h.chans, ch)
	}
}

// publish delivers msg to every subscriber and returns how many received it.
// A subscriber that cannot keep up hits its write deadline and is disconnected,
// so one slow client cannot stall publishers forever.
func (h *hub) publish(ch, msg string) int {
	h.mu.RLock()
	subs := make([]*conn, 0, len(h.chans[ch]))
	for c := range h.chans[ch] {
		subs = append(subs, c)
	}
	h.mu.RUnlock()

	v := resp.Arr(resp.BulkString("message"), resp.BulkString(ch), resp.BulkString(msg))
	n := 0
	for _, c := range subs {
		if c.push(v) == nil {
			n++
		}
	}
	return n
}
