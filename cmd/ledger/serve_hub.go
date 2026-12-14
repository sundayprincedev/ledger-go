package main

import (
	"bytes"
	"encoding/json"
	"io"
	"sync"
	"sync/atomic"
)

const backlogSize = 1500

type termLine struct {
	Seq  uint64 `json:"seq"`
	Text string `json:"text"`
}

type event struct {
	name string
	data []byte
}

type hub struct {
	mu      sync.Mutex
	seq     uint64
	partial []byte
	backlog []termLine
	state   []byte
	clients map[chan event]struct{}
	mirror  io.Writer
}

func newHub(mirror io.Writer) *hub {
	return &hub{clients: make(map[chan event]struct{}), mirror: mirror}
}

func (h *hub) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.mirror != nil {
		_, _ = h.mirror.Write(p)
	}

	h.partial = append(h.partial, p...)
	for {
		i := bytes.IndexByte(h.partial, '\n')
		if i < 0 {
			break
		}
		h.addLocked(string(h.partial[:i]))
		h.partial = h.partial[i+1:]
	}
	return len(p), nil
}

func (h *hub) addLocked(text string) {
	h.seq++
	line := termLine{Seq: h.seq, Text: text}
	h.backlog = append(h.backlog, line)
	if len(h.backlog) > backlogSize {
		h.backlog = h.backlog[len(h.backlog)-backlogSize:]
	}
	data, err := json.Marshal(line)
	if err != nil {
		return
	}
	h.broadcastLocked(event{name: "line", data: data})
}

func (h *hub) publishState(data []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if bytes.Equal(data, h.state) {
		return
	}
	h.state = data
	h.broadcastLocked(event{name: "state", data: data})
}

func (h *hub) broadcastLocked(ev event) {
	for ch := range h.clients {
		select {
		case ch <- ev:
		default:
			delete(h.clients, ch)
			close(ch)
		}
	}
}

func (h *hub) subscribe() (chan event, []byte, []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()

	ch := make(chan event, 512)
	h.clients[ch] = struct{}{}

	backlog, _ := json.Marshal(h.backlog)
	state := append([]byte(nil), h.state...)
	return ch, backlog, state
}

func (h *hub) unsubscribe(ch chan event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.clients[ch]; ok {
		delete(h.clients, ch)
		close(ch)
	}
}

type gatedWriter struct {
	w      io.Writer
	killed *atomic.Bool
}

func (g gatedWriter) Write(p []byte) (int, error) {
	if g.killed.Load() {
		return len(p), nil
	}
	return g.w.Write(p)
}
