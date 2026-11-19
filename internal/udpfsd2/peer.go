package udpfsd2

import (
	"context"
	"errors"
	"hash/crc32"
	"log"
	"net"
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
	lastRx atomic.Int64 // UnixNano of the last packet from the client

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	epoch    uint8
	gen      uint64 // bumped by every HELLO that resets the session
	dead     bool   // a reply hit ErrDeadPeer since the last reset
	fifo     []*req
	pending  map[uint32]*req // queued, executing or sending
	ring     [dedupeRing]ringEntry
	ringNext int
	wake     chan struct{}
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
		slots:   make(chan struct{}, s.cfg.QueuedReplies),
	}
	p.addr.Store(addr)
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.sess = udprdma2.NewSession(udprdma2.Config{
		MaxPayload:      maxPayload,
		DeadPeer:        s.cfg.DeadPeer,
		DeliverUnposted: true,
		CC:              udprdma2.NewBBRLite(16, 4, udprdma2.MaxWindow),
		Epoch:           epoch,
	}, func(b []byte) error {
		_, err := s.data.WriteToUDP(b, p.addr.Load())
		return err
	})
	p.wg.Add(2)
	go p.dispatch()
	go p.work()
	return p
}

// hello handles a HELLO for this existing session. A HELLO carrying the
// current epoch is a retransmission (the client has not seen our
// HELLO_ACK yet): it is only re-acknowledged. A new epoch resets the
// transport, failing in-flight replies with ErrReset; the client re-issues
// its outstanding requests in the new epoch.
func (p *peer) hello(epoch uint8, maxPayload int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if epoch == p.epoch {
		// Same epoch: a retransmitted HELLO or another MTU probe of the
		// same exchange; the client uses the largest answered probe.
		if maxPayload > p.sess.MaxPayload() {
			p.sess.SetMaxPayload(maxPayload)
		}
		return
	}
	p.sess.SetMaxPayload(maxPayload)
	p.epoch = epoch
	p.gen++
	p.dead = false
	p.sess.Reset(epoch)
	p.srv.stats.resets.Add(1)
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

func (p *peer) enqueue(m udprdma2.Message) {
	var t udpfs.MsgType
	if len(m.AppHdr) > 0 {
		t = udpfs.MsgType(m.AppHdr[0])
	} else if len(m.Data) > 0 {
		t = udpfs.MsgType(m.Data[0])
	}
	r := &req{
		id:       m.RequestID,
		fp:       fingerprint(m.AppHdr, m.Data),
		hdr:      m.AppHdr,
		data:     m.Data,
		mutating: isMutating(t, len(m.AppHdr)),
	}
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
	p.pending[r.id] = r
	p.fifo = append(p.fifo, r)
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// work executes requests in arrival order (writes are applied in request
// order) and queues each reply on the transport without waiting for the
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
			rep := p.srv.execute(p.id, r.hdr, r.data)
			r.rep = &rep
			if p.srv.cfg.Verbose {
				log.Printf("udpfsd2: session %08x req %d type 0x%02x: %v", p.id, r.id, firstByte(r.hdr), time.Since(t0))
			}
			if r.mutating {
				p.remember(r)
			}
		}
		r.hdr, r.data = nil, nil // request bytes no longer needed
		p.send(r)
	}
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
			p.mu.Unlock()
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
