package yamux

import (
	"io"
	"sync"
)

// recvQueue holds a stream's received, unread data as a queue of chunks from
// size-class pools. A frame is read into the tail chunk if it fits, else into
// a new chunk just big enough for it; Read returns each chunk to its pool once
// drained. Unread data is never moved and a drained stream holds nothing.
//
// A stalled stream holds its unread data, at most the window, plus rounding:
// each chunk is up to twice the frame it was cut for, and a chunk the reader
// has partly consumed is held whole until it drains. Frames that fill chunks
// keep that close to the window; the worst case, frames just over a chunk
// size behind a large head chunk the reader has nearly finished, approaches
// three times. A bytes.Buffer held about twice the window as soon as a
// stream backed up, and kept its largest burst for the stream's life.
type recvQueue struct {
	chunks []recvChunk
	head   int
	n      int
}

type recvChunk struct {
	p    *[]byte // from chunkPools[class]; nil if too big to pool
	buf  []byte
	r, w int
}

const (
	minChunkShift = 11 // 2 KiB
	maxChunkShift = 18 // 256 KiB, the default stream window
)

// keepChunkIndex is the most chunk slots a drained queue keeps.
const keepChunkIndex = 4

var chunkPools [maxChunkShift - minChunkShift + 1]sync.Pool

func init() {
	for i := range chunkPools {
		size := 1 << (minChunkShift + i)
		chunkPools[i].New = func() any { b := make([]byte, size); return &b }
	}
}

// chunkClass is the index of the smallest pooled size that holds n, or -1.
func chunkClass(n int) int {
	for i := range chunkPools {
		if n <= 1<<(minChunkShift+i) {
			return i
		}
	}
	return -1
}

func (q *recvQueue) Len() int { return q.n }

// Fill reads exactly n bytes from r into the queue. On error the bytes read
// so far are kept.
func (q *recvQueue) Fill(r io.Reader, n int) (int, error) {
	if len(q.chunks) > q.head {
		if t := &q.chunks[len(q.chunks)-1]; len(t.buf)-t.w >= n {
			m, err := io.ReadFull(r, t.buf[t.w:t.w+n])
			t.w += m
			q.n += m
			return m, err
		}
	}
	c := recvChunk{}
	if i := chunkClass(n); i >= 0 {
		c.p = chunkPools[i].Get().(*[]byte)
		c.buf = *c.p
	} else {
		c.buf = make([]byte, n)
	}
	m, err := io.ReadFull(r, c.buf[:n])
	if m == 0 {
		c.release()
		return 0, err
	}
	c.w = m
	q.n += m
	q.chunks = append(q.chunks, c)
	return m, err
}

// Read copies unread data into b, releasing chunks it drains.
func (q *recvQueue) Read(b []byte) int {
	total := 0
	for total < len(b) && q.head < len(q.chunks) {
		c := &q.chunks[q.head]
		m := copy(b[total:], c.buf[c.r:c.w])
		c.r += m
		total += m
		q.n -= m
		if c.r == c.w {
			c.release()
			q.chunks[q.head] = recvChunk{}
			q.head++
		}
	}
	switch {
	case q.head == len(q.chunks):
		// Keep a small index for the next frames; drop one a burst grew,
		// so an idle stream does not hold metadata sized to its burst.
		if cap(q.chunks) > keepChunkIndex {
			q.chunks = nil
		} else {
			q.chunks = q.chunks[:0]
		}
		q.head = 0
	case q.head > len(q.chunks)/2:
		// A reader that never quite drains would otherwise grow the slice
		// without bound: move the unread chunks to the front.
		n := copy(q.chunks, q.chunks[q.head:])
		for i := n; i < len(q.chunks); i++ {
			q.chunks[i] = recvChunk{}
		}
		q.chunks = q.chunks[:n]
		q.head = 0
	}
	return total
}

// Release drops everything, returning chunks to their pools.
func (q *recvQueue) Release() {
	for i := q.head; i < len(q.chunks); i++ {
		q.chunks[i].release()
	}
	q.chunks, q.head, q.n = nil, 0, 0
}

func (c *recvChunk) release() {
	if c.p != nil {
		chunkPools[chunkClass(len(c.buf))].Put(c.p)
		c.p = nil
	}
	c.buf = nil
}
