package yamux

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestRecvQueueKeepsOrderAndReleases(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	var q recvQueue
	var sent, got []byte
	for i := 0; i < 2000; i++ {
		if rng.Intn(2) == 0 {
			n := 1 + rng.Intn(70<<10) // spans pooled classes and unpooled
			if rng.Intn(4) == 0 {
				n = 1 + rng.Intn(64)
			}
			frame := make([]byte, n)
			rng.Read(frame)
			m, err := q.Fill(bytes.NewReader(frame), n)
			if err != nil || m != n {
				t.Fatalf("fill: %d %v", m, err)
			}
			sent = append(sent, frame...)
		} else {
			b := make([]byte, 1+rng.Intn(40<<10))
			got = append(got, b[:q.Read(b)]...)
		}
		if q.Len() != len(sent)-len(got) {
			t.Fatalf("Len %d, want %d", q.Len(), len(sent)-len(got))
		}
	}
	for q.Len() > 0 {
		b := make([]byte, 4096)
		got = append(got, b[:q.Read(b)]...)
	}
	if !bytes.Equal(sent, got) {
		t.Fatal("data came back changed or out of order")
	}
	if len(q.chunks) != 0 || q.head != 0 {
		t.Fatalf("a drained queue still holds %d chunks", len(q.chunks)-q.head)
	}
}

func TestRecvQueueShortFillKeepsWhatArrived(t *testing.T) {
	var q recvQueue
	m, err := q.Fill(bytes.NewReader([]byte("abc")), 10)
	if err == nil || m != 3 || q.Len() != 3 {
		t.Fatalf("got %d %v len %d", m, err, q.Len())
	}
}

// TestRecvQueueStaysBoundedWhenNeverDrained: a reader that always leaves
// data unread must not grow the chunk slice with every frame.
func TestRecvQueueStaysBoundedWhenNeverDrained(t *testing.T) {
	var q recvQueue
	frame := make([]byte, 3000) // too big to share a 4 KiB chunk
	b := make([]byte, 3000)
	for i := 0; i < 10000; i++ {
		if _, err := q.Fill(bytes.NewReader(frame), len(frame)); err != nil {
			t.Fatal(err)
		}
		if q.Len() > len(frame) {
			q.Read(b) // one frame's worth: one chunk always left unread
		}
	}
	if cap(q.chunks) > 16 {
		t.Fatalf("chunk slice grew to cap %d with 2 chunks live", cap(q.chunks))
	}
}
