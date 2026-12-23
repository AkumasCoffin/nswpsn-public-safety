// Package queue implements a disk-backed, bounded, FIFO queue of buffered pager
// messages awaiting upload to the backend relay.
//
// On-disk format: one file per message named "<20-digit-zero-padded-unixnano>-<rand4>.call"
// so that a lexical sort of filenames equals FIFO order. Each file contains:
//
//	line 1: the Content-Type header value
//	line 2: (blank)
//	rest:   the raw request body bytes, verbatim
//
// Writes are atomic (temp file + rename). Files persist across restarts so the
// sender resumes where it left off.
package queue

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// SendResult tells the sender loop what to do with an item after send().
type SendResult int

const (
	// SendOK: upload succeeded — delete the item.
	SendOK SendResult = iota
	// SendDrop: permanent failure (400/401/403/411/413) — delete without retry.
	SendDrop
	// SendRetry: transient failure — keep the item and retry after backoff.
	SendRetry
)

const (
	fileExt         = ".call"
	tmpExt          = ".tmp"
	defaultMaxBytes = 2 << 30 // 2 GiB
	defaultMaxCount = 5000
	backoffInitial  = 1 * time.Second
	backoffMax      = 60 * time.Second
)

// Queue is a FIFO, disk-backed, bounded message buffer. Safe for concurrent use.
type Queue struct {
	dir      string
	maxBytes int64
	maxCount int

	mu       sync.Mutex // guards on-disk mutations to keep bound enforcement consistent
	lastNano int64      // last filename timestamp used; monotonic guard against clock step-back
}

// Open initializes a queue rooted at dir. maxBytes<=0 and maxCount<=0 fall back
// to defaults (2 GiB / 5000 items).
func Open(dir string, maxBytes int64, maxCount int) (*Queue, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create queue dir %q: %w", dir, err)
	}
	if maxBytes <= 0 {
		maxBytes = defaultMaxBytes
	}
	if maxCount <= 0 {
		maxCount = defaultMaxCount
	}
	q := &Queue{dir: dir, maxBytes: maxBytes, maxCount: maxCount}
	// Clean up any stale temp files from a crashed write.
	q.cleanupTemps()
	return q, nil
}

func (q *Queue) cleanupTemps() {
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), tmpExt) {
			_ = os.Remove(filepath.Join(q.dir, e.Name()))
		}
	}
}

// Enqueue atomically persists one message. If the queue is over either bound after
// adding, the oldest items are deleted until it is under both bounds.
func (q *Queue) Enqueue(contentType string, body []byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	// Filenames sort by timestamp for FIFO / drop-oldest. Guard against a wall-clock
	// step-back (NTP) by clamping strictly forward, so a newer message can never sort
	// before an older queued one and get mis-dropped or drained out of order.
	nano := time.Now().UnixNano()
	if nano <= q.lastNano {
		nano = q.lastNano + 1
	}
	q.lastNano = nano

	name := fmt.Sprintf("%020d-%s%s", nano, rand4(), fileExt)
	final := filepath.Join(q.dir, name)
	tmp := final + tmpExt

	var buf bytes.Buffer
	buf.WriteString(contentType)
	buf.WriteByte('\n')
	buf.WriteByte('\n')
	buf.Write(body)

	// Write + fsync BEFORE the atomic rename so a hard power loss can't surface a
	// zero/partial .call file that was already 200-ACKed to the relay caller (the
	// package's durability contract).
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("write queue temp: %w", err)
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write queue temp: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("fsync queue temp: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close queue temp: %w", err)
	}
	if err := os.Rename(tmp, final); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("commit queue item: %w", err)
	}

	q.enforceBounds()
	return nil
}

// enforceBounds deletes the oldest items while over maxCount or maxBytes.
// Caller must hold q.mu.
func (q *Queue) enforceBounds() {
	files := q.sortedFiles()
	var total int64
	for _, f := range files {
		total += f.size
	}

	dropped := 0
	i := 0
	for len(files)-i > q.maxCount || total > q.maxBytes {
		if i >= len(files) {
			break
		}
		f := files[i]
		if err := os.Remove(filepath.Join(q.dir, f.name)); err == nil {
			total -= f.size
			dropped++
		}
		i++
	}
	if dropped > 0 {
		log.Printf("queue: bounds exceeded, dropped %d oldest item(s) (maxCount=%d maxBytes=%d)", dropped, q.maxCount, q.maxBytes)
	}
}

type fileInfo struct {
	name string
	size int64
}

// sortedFiles returns .call files sorted lexically (== FIFO oldest-first).
func (q *Queue) sortedFiles() []fileInfo {
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		return nil
	}
	var out []fileInfo
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), fileExt) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		out = append(out, fileInfo{name: e.Name(), size: info.Size()})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// Depth returns the number of queued .call files.
func (q *Queue) Depth() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.sortedFiles())
}

// oldest returns the oldest queued item's filename, or "" if empty.
func (q *Queue) oldest() string {
	q.mu.Lock()
	defer q.mu.Unlock()
	files := q.sortedFiles()
	if len(files) == 0 {
		return ""
	}
	return files[0].name
}

// readItem parses a queue file into its Content-Type and body.
func (q *Queue) readItem(name string) (contentType string, body []byte, err error) {
	raw, err := os.ReadFile(filepath.Join(q.dir, name))
	if err != nil {
		return "", nil, err
	}
	// Split on the first blank line: header line, blank, body.
	idx := bytes.Index(raw, []byte("\n\n"))
	if idx < 0 {
		return "", nil, fmt.Errorf("malformed queue item %q", name)
	}
	contentType = string(raw[:idx])
	body = raw[idx+2:]
	return contentType, body, nil
}

func (q *Queue) remove(name string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	_ = os.Remove(filepath.Join(q.dir, name))
}

// Item is one queued upload, read back for sending.
type Item struct {
	Name        string
	ContentType string
	Body        []byte
}

// batch reads up to max items in FIFO order, dropping unreadable ones on the
// way (a corrupt file must not wedge the queue — same rule the single-item
// loop always had).
func (q *Queue) batch(max int) []Item {
	items := make([]Item, 0, max)
	for _, f := range q.sortedFiles() {
		if len(items) >= max {
			break
		}
		contentType, body, err := q.readItem(f.name)
		if err != nil {
			log.Printf("queue: dropping unreadable item %q: %v", f.name, err)
			q.remove(f.name)
			continue
		}
		items = append(items, Item{Name: f.name, ContentType: contentType, Body: body})
	}
	return items
}

// RunSender drains the queue in FIFO order until ctx is cancelled, up to
// maxBatch items per send() call. send returns one SendResult PER ITEM, by
// index: OK and Drop delete the item, Retry keeps it for the next pass.
//
// Batching exists for the backlog case: a queue that built up through an
// outage (seen at 3,699 items) used to drain one HTTP round trip per message.
// The steady state is batches of one and behaves exactly as the old
// single-item loop did.
//
// A short result slice marks the unanswered tail as Retry — losing an answer
// must never delete a message (the same ack-means-delete rule the backend's
// rate limiters follow).
func (q *Queue) RunSender(ctx context.Context, maxBatch int, send func(items []Item) []SendResult) {
	if maxBatch < 1 {
		maxBatch = 1
	}
	backoff := backoffInitial
	for {
		if ctx.Err() != nil {
			return
		}

		items := q.batch(maxBatch)
		if len(items) == 0 {
			// Empty — wait a bit before polling again.
			if !sleepCtx(ctx, 500*time.Millisecond) {
				return
			}
			backoff = backoffInitial
			continue
		}

		results := send(items)
		retries := 0
		for i, it := range items {
			res := SendRetry
			if i < len(results) {
				res = results[i]
			}
			switch res {
			case SendOK:
				q.remove(it.Name)
			case SendDrop:
				log.Printf("queue: dropping item %q (permanent send failure)", it.Name)
				q.remove(it.Name)
			case SendRetry:
				retries++
			}
		}

		if retries > 0 {
			d := jitter(backoff)
			log.Printf("queue: %d/%d items retryable, backing off %s (depth=%d)", retries, len(items), d.Round(time.Millisecond), q.Depth())
			if !sleepCtx(ctx, d) {
				return
			}
			backoff *= 2
			if backoff > backoffMax {
				backoff = backoffMax
			}
		} else {
			backoff = backoffInitial
		}
	}
}

// sleepCtx sleeps for d or until ctx is cancelled. Returns false if cancelled.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// jitter adds up to +25% random jitter to d.
func jitter(d time.Duration) time.Duration {
	var b [2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return d
	}
	frac := float64(uint16(b[0])<<8|uint16(b[1])) / 65535.0 // 0..1
	return d + time.Duration(float64(d)*0.25*frac)
}

func rand4() string {
	var b [2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "0000"
	}
	return hex.EncodeToString(b[:])
}
