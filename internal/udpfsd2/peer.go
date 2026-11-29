package udpfsd2

import (
	"context"
	"errors"
	"hash/crc32"
	"log"
	"net"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pcm720/udpfsd/udpfs"
	"github.com/pcm720/udpfsd/udprdma2"
)

// dedupeRing is the number of mutating-request replies remembered per
// session, keyed by request_id (plan: "keep last 64 per session").
const dedupeRing = 64

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// fingerprint identifies a request's content, so a request_id reused by a
// client for a different request is not mistaken for a re-issue.
func fingerprint(hdr, data []byte) uint64 {
	return uint64(crc32.Checksum(hdr, castagnoli))<<32 ^ uint64(crc32.Checksum(data, castagnoli)) ^ uint64(len(data))
}

type ringEntry struct {
	valid bool
	id    uint32
	fp    uint64
	rep   reply
}

// req is one request from receipt until its reply has been delivered (or
// abandoned).
type req struct {
	id       uint32
	fp       uint64
	hdr      []byte
	data     []byte
	mutating bool
	rep      *reply // set once executed (or answered from the ring)
	sending  bool
	sendGen  uint64 // p.gen when the reply was queued on the transport
	resend   bool   // a re-issue arrived after sendGen; resend on ErrReset
}

// peer is one client session. Locking order: peer.mu, then the Session's
// own lock (SendMessageAsync and Reset are called with peer.mu held, so
// "queue a reply" and "HELLO resets the epoch" are atomic with respect to
// each other).
type peer struct {
	srv    *Server
	id     uint32
	addr   atomic.Pointer[net.UDPAddr]
	sess   *udprdma2.Session
	lastRx atomic.Int64      // UnixNano of the last packet from the client
	dev    udprdma2.DeviceID // with Config.Keys: the device that opened the session (s.mu)

	cc        *udprdma2.BBRLite
	txBytes   atomic.Uint64 // bytes handed to the UDP socket for this session
	rebinds   atomic.Uint64
	tagCache  atomic.Pointer[[]string] // metric tags; rebuilt when the peer address changes
	completed atomic.Uint64            // requests executed (progress marker for stalls)
	// ran is set when the session accepts its first request (into its
	// queue). Until then the session is "fresh": it has no handles and
	// nothing to resume. R22: every HELLO_ACK's resumed flag is exactly
	// ran, for a reset and for a same-epoch duplicate alike.
	ran atomic.Bool
	// quiet is set when another session takes this session's client
	// address (M4): the transport sends nothing until this session's next
	// HELLO, so un-ACKed replies are not retransmitted at the new session's
	// client for up to DeadPeer.
	quiet atomic.Bool

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	epoch    uint8
	gen      uint64 // bumped by every HELLO that resets the session
	dead     bool   // a reply hit ErrDeadPeer since the last reset
	fifo     []*req
	fifoB    int             // request bytes in fifo
	mutating int             // mutating requests queued or executing (R13)
	pending  map[uint32]*req // queued, executing or sending
	ring     [dedupeRing]ringEntry
	ringNext int
	wake     chan struct{}
	space    chan struct{} // signalled when the FIFO shrinks
	slots    chan struct{} // replies handed to the transport (QueuedReplies)
}

func (s *Server) newPeer(id uint32, addr *net.UDPAddr, epoch uint8, maxPayload int) *peer {
	p := &peer{
		srv:     s,
		id:      id,
		epoch:   epoch,
		gen:     1,
		pending: map[uint32]*req{},
		wake:    make(chan struct{}, 1),
		space:   make(chan struct{}, 1),
		slots:   make(chan struct{}, s.cfg.QueuedReplies),
	}
	p.addr.Store(addr)
	p.setTags(addr)
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.cc = udprdma2.NewBBRLite(16, 4, udprdma2.MaxWindow)
	p.sess = udprdma2.NewSession(udprdma2.Config{
		MaxPayload:      maxPayload,
		DeadPeer:        s.cfg.DeadPeer,
		DeliverUnposted: true,
		CC:              p.cc,
		Epoch:           epoch,
		MaxBurst:        s.cfg.MaxBurst,
	}, func(b []byte) error {
		if p.quiet.Load() {
			return nil // displaced: see quiesce
		}
		n, err := s.data.WriteToUDP(b, p.addr.Load())
		p.txBytes.Add(uint64(n))
		return err
	})
	p.wg.Add(3)
	go p.dispatch()
	go p.work()
	go p.emitMetrics()
	return p
}

// hello handles a HELLO for this existing session and reports whether to
// answer it. Epochs move forward only: one 1..127 ahead (serial
// arithmetic) resets the transport, failing in-flight replies with
// ErrReset (the client re-issues its outstanding requests); the current
// epoch is a retransmission or another MTU probe and is only re-answered;
// anything else is a delayed HELLO from an older epoch and is ignored.
// The payload is the one of the most recent HELLO answered, which is the
// probe the client settles on.
func (p *peer) hello(epoch uint8, maxPayload int) (ok, resumed bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	d := epoch - p.epoch
	if d < 128 {
		p.quiet.Store(false) // our client is back (any answered HELLO)
	}
	switch {
	case d == 0:
		// Retransmission or another probe of the current epoch: re-answer.
		// R22: resumed = whether this session has accepted any request.
		p.sess.SetMaxPayload(maxPayload)
		return true, p.ran.Load()
	case d >= 128:
		return false, false
	}
	p.sess.SetMaxPayload(maxPayload)
	p.epoch = epoch
	p.gen++
	p.dead = false
	// R22: a fresh session (no request accepted since it was created, e.g.
	// one a restarted server created from the client's resume HELLO whose
	// answers were all lost) answers resumed = 0 whatever the epoch delta.
	p.sess.Reset(epoch)
	p.srv.stats.resets.Add(1)
	return true, p.ran.Load()
}

// sameEpoch reports whether epoch is the session's current one.
func (p *peer) sameEpoch(epoch uint8) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return epoch == p.epoch
}

// quiesce stops the transport of a session whose client address another
// session took: replies being sent fail with ErrReset (so nothing is
// retransmitted) and later sends go nowhere until this session's client
// sends a HELLO again (the next reset re-sends what it still needs, as
// after any stall resume). The session, its dedupe ring and its handle
// ownership are kept.
func (p *peer) quiesce() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.quiet.Store(true)
	p.sess.Reset(p.epoch)
}

func (p *peer) close() {
	p.cancel()
	p.sess.Close()
	p.wg.Wait()
}

// dispatch moves requests from the transport into the FIFO. It never
// blocks on the worker, so the transport keeps ACKing while a slow request
// (e.g. decompression) runs.
func (p *peer) dispatch() {
	defer p.wg.Done()
	for {
		// Bounded FIFO: while full, leave requests in the transport.
		for p.full() {
			select {
			case <-p.space:
			case <-p.sess.Done():
				return
			case <-p.ctx.Done():
				return
			}
		}
		var m udprdma2.Message
		select {
		case m = <-p.sess.Incoming():
		case <-p.sess.Done():
			return
		case <-p.ctx.Done():
			return
		}
		p.lastRx.Store(time.Now().UnixNano())
		p.enqueue(m)
	}
}

func (p *peer) full() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.fifo) >= maxQueuedRequests || p.fifoB >= maxQueuedBytes
}

func (p *peer) enqueue(m udprdma2.Message) {
	t := msgType(m.AppHdr, m.Data)
	r := &req{
		id:       m.RequestID,
		fp:       fingerprint(m.AppHdr, m.Data),
		hdr:      m.AppHdr,
		data:     m.Data,
		mutating: isMutating(t, len(m.AppHdr)),
	}
	p.ran.Store(true) // R22: a request was accepted; the session is not fresh
	p.mu.Lock()
	defer p.mu.Unlock()
	if old := p.pending[r.id]; old != nil && old.fp == r.fp {
		// A re-issue of a request we still hold. If its reply was queued in
		// an earlier epoch, that send fails with ErrReset (or ErrDeadPeer)
		// and must be repeated; if queued in this epoch it will arrive.
		if old.sending && old.sendGen != p.gen {
			old.resend = true
		}
		if old.mutating {
			p.srv.stats.writeDups.Add(1)
		}
		p.srv.stats.reissuesDropped.Add(1)
		return
	}
	if r.mutating {
		for i := range p.ring {
			e := &p.ring[i]
			if e.valid && e.id == r.id && e.fp == r.fp {
				rep := e.rep
				r.rep = &rep
				p.srv.stats.writeDups.Add(1)
				break
			}
		}
	}
	if r.mutating && r.rep == nil {
		if p.mutating > 0 {
			p.srv.stats.mutatingOverlap.Add(1)
		}
		p.mutating++
	}
	p.pending[r.id] = r
	p.fifo = append(p.fifo, r)
	p.fifoB += len(r.hdr) + len(r.data)
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// work executes requests in arrival order and queues each reply on the transport without waiting for the
// previous reply's ACKs, up to QueuedReplies at once, so replies stream
// back to back.
func (p *peer) work() {
	defer p.wg.Done()
	for {
		select { // a reply slot first: bounds replies held in memory
		case p.slots <- struct{}{}:
		case <-p.ctx.Done():
			return
		}
		r := p.next()
		if r == nil {
			return
		}
		if r.rep == nil {
			t0 := time.Now()
			rep := p.run(r)
			r.rep = &rep
			p.completed.Add(1)
			// Execution time only: excludes queueing and reply delivery.
			p.srv.cfg.Metrics.Histogram("udpfsd.request_ms", float64(time.Since(t0).Microseconds())/1000, p.tags()...)
			if p.srv.cfg.Verbose {
				log.Printf("udpfsd2: session %08x req %d type 0x%02x: %v", p.id, r.id, firstByte(r.hdr), time.Since(t0))
			}
			if r.mutating {
				p.remember(r) // also ends its R13 "outstanding" span
			}
		}
		r.hdr, r.data = nil, nil // request bytes no longer needed
		p.send(r)
	}
}

// run executes r, turning a panic (a malformed request hitting a bug) into
// an -EIO reply instead of taking the server down.
func (p *peer) run(r *req) (rep reply) {
	defer func() {
		if e := recover(); e != nil {
			log.Printf("udpfsd2: session %08x req %d type 0x%02x panicked: %v\n%s", p.id, r.id, firstByte(r.hdr), e, debug.Stack())
			rep = errReply(msgType(r.hdr, r.data), -udpfs.EIO)
		}
	}()
	return p.srv.execute(p, r.hdr, r.data)
}

func firstByte(b []byte) byte {
	if len(b) == 0 {
		return 0
	}
	return b[0]
}

func (p *peer) next() *req {
	for {
		p.mu.Lock()
		if len(p.fifo) > 0 {
			r := p.fifo[0]
			p.fifo[0] = nil
			p.fifo = p.fifo[1:]
			p.fifoB -= len(r.hdr) + len(r.data)
			p.mu.Unlock()
			select {
			case p.space <- struct{}{}:
			default:
			}
			return r
		}
		p.mu.Unlock()
		select {
		case <-p.wake:
		case <-p.ctx.Done():
			return nil
		}
	}
}

func (p *peer) remember(r *req) {
	p.mu.Lock()
	p.ring[p.ringNext] = ringEntry{valid: true, id: r.id, fp: r.fp, rep: *r.rep}
	p.ringNext = (p.ringNext + 1) % dedupeRing
	p.mutating--
	p.mu.Unlock()
}

// send queues r's reply and waits for it in the background, releasing the
// reply slot when it is delivered or abandoned.
func (p *peer) send(r *req) {
	p.mu.Lock()
	r.sending, r.resend, r.sendGen = true, false, p.gen
	ch := p.sess.SendMessageAsync(r.id, r.rep.hdr, r.rep.data)
	p.mu.Unlock()
	go func() {
		defer func() { <-p.slots }()
		for {
			var err error
			select {
			case err = <-ch:
			case <-p.ctx.Done():
				return
			}
			p.mu.Lock()
			if errors.Is(err, udprdma2.ErrDeadPeer) && !p.dead {
				p.dead = true
				p.srv.stats.deadPeers.Add(1)
				log.Printf("udpfsd2: session %08x: client unreachable for %v; keeping session for resume", p.id, p.srv.cfg.DeadPeer)
			}
			retry := (errors.Is(err, udprdma2.ErrReset) || errors.Is(err, udprdma2.ErrDeadPeer)) && r.resend
			if retry {
				r.resend, r.sendGen = false, p.gen
				ch = p.sess.SendMessageAsync(r.id, r.rep.hdr, r.rep.data)
				p.mu.Unlock()
				continue
			}
			// Delivered, or abandoned: a later re-issue is answered from
			// the dedupe ring (mutating) or executed again (reads).
			if p.pending[r.id] == r {
				delete(p.pending, r.id)
			}
			p.mu.Unlock()
			return
		}
	}()
}
