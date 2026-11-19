// Package linkemu emulates one direction of a lossy, high-latency network
// link in-process, for deterministic testing of the UDPRDMA v2 transport.
// Join two Sessions with two Links, one per direction.
package linkemu

import (
	"container/heap"
	"math/rand"
	"sync"
	"time"
)

// Outage is a window during which every packet sent is dropped. At is
// relative to Link creation.
type Outage struct{ At, For time.Duration }

// Config describes the emulated link. The zero value is a perfect,
// zero-latency, unlimited link.
type Config struct {
	Delay, Jitter time.Duration // propagation delay plus uniform [0,Jitter]
	Loss          float64       // independent loss probability (good state)
	BurstLoss     float64       // per-packet probability of entering the bad state
	BurstLen      float64       // mean bad-state length in packets
	Reorder       float64       // probability a packet is delayed past its successor
	// RateBps is the serialization rate in bits/s; 0 = unlimited.
	RateBps int64
	// QueueLen bounds the packets waiting behind the rate limiter (including
	// the one being serialized): a packet arriving when QueueLen are queued
	// is dropped (drop-tail). 0 = unbounded: a sender faster than RateBps
	// sees ever-growing latency and no drops. Ignored without RateBps.
	QueueLen int
	Outages  []Outage
	Seed     int64
}

// Stats counts packets handed to Send, dropped (for any reason), and
// delivered. QueueDropped is the subset of Dropped lost to QueueLen.
type Stats struct{ Sent, Dropped, Delivered, QueueDropped uint64 }

// reorderExtra is the additional delay given to a reordered packet, on top of
// Jitter, so that it lands behind packets sent shortly after it.
const reorderExtra = 10 * time.Millisecond

type item struct {
	due  time.Time
	seq  uint64
	data []byte
}

type itemHeap []item

func (h itemHeap) Len() int { return len(h) }
func (h itemHeap) Less(i, j int) bool {
	if h[i].due.Equal(h[j].due) {
		return h[i].seq < h[j].seq
	}
	return h[i].due.Before(h[j].due)
}
func (h itemHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *itemHeap) Push(x any)   { *h = append(*h, x.(item)) }
func (h *itemHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	old[n-1] = item{}
	*h = old[:n-1]
	return it
}

// Link is one direction of the emulated link.
type Link struct {
	cfg     Config
	deliver func([]byte)
	start   time.Time

	mu       sync.Mutex
	rng      *rand.Rand
	bad      bool        // Gilbert-Elliott state
	nextFree time.Time   // when the rate limiter is next idle
	lastDue  time.Time   // due time of the last non-reordered packet (FIFO clamp)
	departs  []time.Time // serialization end times of queued packets (QueueLen only)
	seq      uint64
	q        itemHeap
	stats    Stats
	closed   bool

	wake chan struct{}
	done chan struct{}
	wg   sync.WaitGroup
}

// New starts a Link that calls deliver (from a single goroutine, in arrival
// order) for each packet that survives the link.
func New(cfg Config, deliver func([]byte)) *Link {
	l := &Link{
		cfg:     cfg,
		deliver: deliver,
		start:   time.Now(),
		rng:     rand.New(rand.NewSource(cfg.Seed)),
		wake:    make(chan struct{}, 1),
		done:    make(chan struct{}),
	}
	l.wg.Add(1)
	go l.run()
	return l
}

// Send queues a copy of b. It never blocks.
func (l *Link) Send(b []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.stats.Sent++

	// Always draw the same number of random values per packet so the
	// decision stream depends only on Seed and send order.
	uEnter, uExit, uLoss := l.rng.Float64(), l.rng.Float64(), l.rng.Float64()
	uJit, uRe := l.rng.Float64(), l.rng.Float64()

	now := time.Now()
	drop := false
	if !l.bad && uEnter < l.cfg.BurstLoss {
		l.bad = true
	}
	if l.bad {
		drop = true
		exit := 1.0
		if l.cfg.BurstLen > 1 {
			exit = 1 / l.cfg.BurstLen
		}
		if uExit < exit {
			l.bad = false
		}
	} else if uLoss < l.cfg.Loss {
		drop = true
	}
	if el := now.Sub(l.start); !drop {
		for _, o := range l.cfg.Outages {
			if el >= o.At && el < o.At+o.For {
				drop = true
				break
			}
		}
	}
	if drop {
		l.stats.Dropped++
		return
	}

	// Serialization: packets queue behind each other at RateBps.
	depart := now
	if l.cfg.RateBps > 0 {
		if l.cfg.QueueLen > 0 {
			i := 0
			for i < len(l.departs) && !l.departs[i].After(now) {
				i++
			}
			l.departs = l.departs[i:]
			if len(l.departs) >= l.cfg.QueueLen {
				l.stats.Dropped++
				l.stats.QueueDropped++
				return
			}
		}
		if l.nextFree.After(depart) {
			depart = l.nextFree
		}
		depart = depart.Add(time.Duration(int64(len(b)) * 8 * int64(time.Second) / l.cfg.RateBps))
		l.nextFree = depart
		if l.cfg.QueueLen > 0 {
			l.departs = append(l.departs, depart)
		}
	}
	delay := l.cfg.Delay + time.Duration(uJit*float64(l.cfg.Jitter))
	due := depart.Add(delay)
	if uRe < l.cfg.Reorder {
		// Reordered: extra delay, and it does not move the FIFO baseline.
		due = due.Add(l.cfg.Jitter + reorderExtra)
	} else {
		// Jitter alone must not reorder: clamp to the previous FIFO packet.
		if due.Before(l.lastDue) {
			due = l.lastDue
		}
		l.lastDue = due
	}
	l.seq++
	heap.Push(&l.q, item{due: due, seq: l.seq, data: append([]byte(nil), b...)})
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// SetRate changes RateBps for packets sent from now on (packets already
// queued keep their departure times), e.g. to model a path slowing down.
func (l *Link) SetRate(bps int64) {
	l.mu.Lock()
	l.cfg.RateBps = bps
	l.mu.Unlock()
}

// Stats returns a snapshot of the packet counters.
func (l *Link) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stats
}

// Close stops the link. Undelivered packets are discarded and deliver is not
// called after Close returns. Do not call Close from inside deliver.
func (l *Link) Close() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	l.mu.Unlock()
	close(l.done)
	l.wg.Wait()
}

func (l *Link) run() {
	defer l.wg.Done()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		l.mu.Lock()
		var wait time.Duration = time.Hour
		var ready []byte
		if len(l.q) > 0 {
			if d := time.Until(l.q[0].due); d <= 0 {
				ready = heap.Pop(&l.q).(item).data
			} else {
				wait = d
			}
		}
		l.mu.Unlock()

		if ready != nil {
			select {
			case <-l.done:
				return
			default:
			}
			l.deliver(ready)
			l.mu.Lock()
			l.stats.Delivered++
			l.mu.Unlock()
			continue
		}

		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(wait)
		select {
		case <-l.done:
			return
		case <-l.wake:
		case <-timer.C:
		}
	}
}
