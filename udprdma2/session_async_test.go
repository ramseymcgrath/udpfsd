package udprdma2

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pcm720/udpfsd/internal/linkemu"
)

// SendMessageAsync enqueues before returning, so messages queued from one
// goroutine go out (and complete) in call order.
func TestSendMessageAsyncOrder(t *testing.T) {
	p := newPair(t, linkemu.Config{Delay: 5 * time.Millisecond}, linkemu.Config{Delay: 5 * time.Millisecond}, Config{}, Config{})
	var chs []<-chan error
	for id := uint32(1); id <= 8; id++ {
		chs = append(chs, p.cli.SendMessageAsync(id, nil, randBytes(int64(id), 3000)))
	}
	for i := 1; i <= 8; i++ {
		select {
		case m := <-p.srv.Incoming():
			if m.RequestID != uint32(i) || !bytes.Equal(m.Data, randBytes(int64(i), 3000)) {
				t.Fatalf("message %d: got id %d", i, m.RequestID)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("message %d not delivered", i)
		}
	}
	for i, ch := range chs {
		if err := <-ch; err != nil {
			t.Fatalf("send %d: %v", i+1, err)
		}
	}
	if err := <-p.cli.SendMessageAsync(MaxRequestID+1, nil, nil); err != ErrBadRequest {
		t.Fatalf("bad id: %v", err)
	}
}

// SetMaxPayload changes segmentation of messages sent afterwards.
func TestSetMaxPayload(t *testing.T) {
	var mu sync.Mutex
	var sizes []int
	s := NewSession(Config{MaxPayload: 1408}, func(b []byte) error {
		mu.Lock()
		sizes = append(sizes, len(b))
		mu.Unlock()
		return nil
	})
	defer s.Close()
	s.SetMaxPayload(1152)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_ = s.SendMessage(ctx, 1, nil, make([]byte, 4000))
	mu.Lock()
	defer mu.Unlock()
	if len(sizes) == 0 || sizes[0] != DataHdrLen+1152 {
		t.Fatalf("first packet %v, want %d", sizes, DataHdrLen+1152)
	}
	if s.MaxPayload() != 1152 {
		t.Fatalf("MaxPayload() = %d", s.MaxPayload())
	}
	s.SetMaxPayload(10) // clamped to the 64-byte floor
	if s.MaxPayload() != 64 {
		t.Fatalf("clamp: %d", s.MaxPayload())
	}
}

// CancelRecv fails the post and later DATA for that id is dropped un-ACKed.
func TestCancelRecv(t *testing.T) {
	s := NewSession(Config{}, func([]byte) error { return nil })
	defer s.Close()
	ch := s.PostRecv(5, make([]byte, 10), nil)
	s.CancelRecv(5)
	if r := <-ch; r.Err != ErrCanceled {
		t.Fatalf("cancel: %+v", r)
	}
	s.OnPacket(MarshalData(Data{Seq: 1, RequestID: 5, Flags: FlagFIRST | FlagFIN, Payload: []byte{1}}))
	if st := s.Stats(); st.DroppedUnposted != 1 {
		t.Fatalf("DroppedUnposted = %d, want 1", st.DroppedUnposted)
	}
	s.CancelRecv(6) // no post: no-op
}
