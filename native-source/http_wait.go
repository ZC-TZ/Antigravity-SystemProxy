//go:build windows

package main

import (
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Only calls that are currently waiting for upstream I/O are timed. A
// downstream write blocked by the client must not look like upstream silence.
type httpWaits struct {
	mu     sync.Mutex
	active map[*httpWait]struct{}
}
type httpWait struct {
	request              context.Context // immutable after publication to Transport
	start                time.Time
	headers, first, more atomic.Int64
}
type httpWaitSnapshot struct {
	Headers   int   `json:"awaiting_final_headers"`
	First     int   `json:"awaiting_first_body_read"`
	More      int   `json:"awaiting_more_body"`
	HeadersMS int64 `json:"max_final_headers_ms"`
	FirstMS   int64 `json:"max_first_body_read_ms"`
	MoreMS    int64 `json:"max_more_body_ms"`
}

func (m *httpWaits) register() *httpWait {
	w := &httpWait{start: time.Now()}
	m.mu.Lock()
	if m.active == nil {
		m.active = make(map[*httpWait]struct{})
	}
	m.active[w] = struct{}{}
	m.mu.Unlock()
	return w
}
func (m *httpWaits) remove(w *httpWait) {
	m.mu.Lock()
	delete(m.active, w)
	m.mu.Unlock()
}
func (m *httpWaits) snapshot() (s httpWaitSnapshot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	for w := range m.active {
		age := func(n int64) int64 { return (now.Sub(w.start) - time.Duration(n-1)).Milliseconds() }
		if n := w.headers.Load(); n > 0 {
			s.Headers++
			s.HeadersMS = max(s.HeadersMS, age(n))
		} else if n := w.first.Load(); n > 0 {
			s.First++
			s.FirstMS = max(s.FirstMS, age(n))
		} else if n := w.more.Load(); n > 0 {
			s.More++
			s.MoreMS = max(s.MoreMS, age(n))
		}
	}
	return
}
func (w *httpWait) mark() int64 { return int64(time.Since(w.start)) + 1 }

type waitBody struct {
	io.ReadCloser
	w        *httpWait
	received bool
}

func (b *waitBody) Read(p []byte) (int, error) {
	slot := &b.w.first
	if b.received {
		slot = &b.w.more
	}
	slot.Store(b.w.mark())
	n, e := b.ReadCloser.Read(p)
	slot.Store(0)
	if n > 0 {
		b.received = true
	}
	return n, e
}

type httpWaitKey struct{}

func (w *httpWait) response(resp *http.Response) {
	// A late WroteRequest (early final response) cannot reopen this stage.
	w.headers.Store(-1)
	if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols && resp.Body != nil && resp.Body != http.NoBody {
		resp.Body = &waitBody{ReadCloser: resp.Body, w: w}
	}
}
