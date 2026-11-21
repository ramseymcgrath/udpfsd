package udprdma2

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// Reliable transport over the v2 wire format: selective repeat with SACK,
// RACK-style loss detection, and an RFC 6298 RTO.
//
// Sequence space. Each direction has one 12-bit DATA sequence stream shared
// by all messages. HELLO occupies seq 0, so after NewSession or Reset the
// first DATA packet in each direction is seq 1 and the receiver's cum starts
// at 0. ACKs carry seq 0 and consume no sequence number.
//
// Messages. A message is FIRST (carries the app header) ... FIN. offset is the
// byte offset of the packet's data within the message's data part. The first
// packet carries MaxPayload-len(appHdr) data bytes, the others MaxPayload.
// A reply is a separate message in the other direction with the request's
// request_id.
//
// Receiving. DATA for a request_id with a buffer posted by PostRecv is
// placed directly into that buffer at its offset. Otherwise, if
// Config.DeliverUnposted is set (server sessions), it is assembled and
// delivered on Incoming(); if not (client sessions), it is dropped
// un-ACKed so the sender retransmits until the buffer is posted.

const (
	defaultMaxPayload = 1408
	defaultDeadPeer   = 60 * time.Second
	defaultWindow     = 64 // packets in flight when Config.CC is nil

	// MaxMessage is the largest message data part (1 MiB + 60 B).
	MaxMessage    = 1<<20 + 60
	maxPartial    = 64 // concurrent partially received incoming messages
	incomingQueue = 64 // Incoming() channel capacity

	ackEvery  = 8                     // ACK after this many unacked DATA packets
	ackDelay  = 20 * time.Millisecond // max delay of an ACK after the first unacked packet
	minReoWnd = time.Millisecond      // floor of the RACK reordering window
	dupThresh = 3                     // SACKed packets above a never-retransmitted hole that mark it lost

	// Pacer (token bucket at CC.PacingRate): the bucket holds up to
	// paceBurst of tokens (at least paceMinBurst packets), so timer slack
	// up to paceBurst costs no rate; a blocked pacer sleeps at least
	// paceMinSleep, never spins.
	paceBurst    = 2 * time.Millisecond
	paceMinBurst = 2
	paceMinSleep = 200 * time.Microsecond
)

var (
	ErrDeadPeer    = errors.New("udprdma2: dead peer")
	ErrReset       = errors.New("udprdma2: session reset")
	ErrClosed      = errors.New("udprdma2: session closed")
	ErrShortBuffer = errors.New("udprdma2: posted buffer too small")
	ErrBadHeader   = errors.New("udprdma2: app header must be a multiple of 4 bytes, <= 60")
	ErrTooLarge    = errors.New("udprdma2: message data exceeds MaxMessage")
	ErrBadRequest  = errors.New("udprdma2: request_id exceeds 24 bits")
	ErrReplaced    = errors.New("udprdma2: posted buffer replaced by a newer PostRecv")
	ErrCanceled    = errors.New("udprdma2: posted buffer canceled")
)

// CongestionControl decides the sending window and pacing rate. The Session
// calls OnAck once per ACK that newly acknowledges packets (acked = how
// many; rtt = a Karn-valid RTT sample from that ACK, or 0 when it only
// acknowledged retransmitted packets), and OnLoss at most once per SRTT when
// SACK/RACK loss detection retransmits, and on every retransmission timeout.
// Window is read before each transmission; the Session clamps it to
// [1, MaxWindow] and the peer's rwnd. PacingRate (packets/s, 0 = unpaced)
// drives a token-bucket pacer for new DATA; retransmissions go out at once
// but draw from the same bucket. Methods are called with the Session lock
// held and must not call back into the Session.
type CongestionControl interface {
	OnAck(acked int, rtt time.Duration)
	OnLoss()
	Window() int
	PacingRate() float64
}

// DeliverySampler is optionally implemented by a CongestionControl that
// wants a per-ACK estimate of packets that reached the peer (for delivery
// rate). OnDelivered is called for every ACK of the current epoch while
// packets are outstanding, including ACKs that acknowledge nothing new;
// appLimited is set when the Session had no queued data to send.
type DeliverySampler interface {
	OnDelivered(n int, appLimited bool)
	// OnLost reports n packets declared lost for the first time (not
	// repeated losses of a retransmission).
	OnLost(n int)
	// OnSent reports n packets transmitted (new or resent).
	OnSent(n int)
	// OnIdle reports that nothing is outstanding any more (after an ACK).
	OnIdle()
}

// Config configures a Session. Zero values select the defaults.
type Config struct {
	MaxPayload int               // data bytes per packet incl. app header; default 1408
	DeadPeer   time.Duration     // no-progress deadline for sends; default 60 s
	CC         CongestionControl // nil = fixed window of 64 packets, unpaced
	Now        func() time.Time  // clock for timestamps; default time.Now
	// DeliverUnposted selects what happens to DATA whose request_id has no
	// posted buffer: true (server) assembles it and delivers it on
	// Incoming(); false (client) drops it un-ACKed so the peer retransmits.
	DeliverUnposted bool
	Epoch           uint8 // initial session epoch (normally set by Reset on HELLO)
	// MaxBurst caps how many new DATA packets go out back to back (0 = no
	// cap). The PS2's network adapter has a 16 KiB receive FIFO (about 12
	// full packets); v1 never had more than 8 packets outstanding. With a
	// cap the pacer bucket never holds more than MaxBurst tokens, and the
	// flight before the first RTT sample is paced at MaxBurst per paceBurst
	// instead of going out unpaced.
	MaxBurst int
}

// RecvResult completes a PostRecv: N data bytes and HdrN header bytes were
// written to the posted buffers.
type RecvResult struct {
	N    int
	HdrN int
	Err  error
}

// Message is a complete message received with no posted buffer.
type Message struct {
	RequestID uint32
	AppHdr    []byte
	Data      []byte
}

// Stats are cumulative Session counters.
type Stats struct {
	DataSent            uint64 // first transmissions
	Retransmits         uint64
	Timeouts            uint64 // RTO firings (each may resend several packets)
	AcksSent            uint64
	AcksRecv            uint64
	DupData             uint64 // DATA already received (re-ACKed)
	DroppedUnposted     uint64 // DATA dropped un-ACKed: no posted buffer
	SendErrors          uint64
	DroppedOversize     uint64 // DATA beyond MaxMessage (un-ACKed)
	DroppedPartialCap   uint64 // DATA starting a 65th partial incoming message (un-ACKed)
	DroppedIncomingFull uint64 // DATA completing a message while Incoming() is full (un-ACKed)
	StaleEpoch          uint64 // DATA/ACK with another epoch (silently dropped)
	SRTT                time.Duration
	RTO                 time.Duration
	MaxRTO              time.Duration // largest RTO armed after a backoff
}

type txMsg struct {
	pkts      [][]byte // marshalled packets; seq patched at first send
	next      int      // next packet to sequence
	remaining int      // packets not yet ACKed
	done      chan error
	finished  bool
}

type txPkt struct {
	b         []byte
	msg       *txMsg
	firstSent time.Time
	lastSent  time.Time
	retx      bool
	acked     bool
	queued    bool // declared lost, waiting in rtxq for the pacer
	queuedAt  time.Time
}

// Session is one end of a v2 connection. All methods are safe for
// concurrent use. send is called without the Session lock held (but
// serialized: one call at a time) and must not retain b after returning
// (linkemu and net.UDPConn both copy).
type Session struct {
	cfg  Config
	send func([]byte) error
	now  func() time.Time

	maxPayload atomic.Int32 // data bytes per packet (SetMaxPayload)

	mu     sync.Mutex
	sendMu sync.Mutex // serializes send; taken while holding mu, never the reverse
	closed bool
	stop   chan struct{}
	timer  *time.Timer

	// transmit side
	epoch        uint8               // current session epoch (R8)
	nextSeq, una uint16              // next seq to assign; oldest unacked (== nextSeq when idle)
	ring         [seqMask + 1]*txPkt // in-flight packets by seq
	queue        []*txMsg            // messages with packets not yet sequenced
	peerRwnd     int
	rto          rto
	rackSent     time.Time // latest send time of a fresh packet the peer has ACKed
	lastLoss     time.Time
	lastProgress time.Time
	lastAckAt    time.Time // last valid ACK (any content): the peer is alive
	ackCum       uint16    // highest cum the peer has reported
	ackHoles     bool      // the last ACK reported holes (non-zero SACK)
	dead         bool
	paceTokens   float64   // pacer bucket, packets (may go negative after retransmits)
	paceLast     time.Time // last refill; zero = bucket not started (full)
	paceAt       time.Time // pacer wake-up; zero = not blocked on pacing
	rtxq         []*txPkt  // lost packets waiting for the pacer

	// receive side
	rx       rxSeq
	unacked  int       // DATA packets received since the last ACK
	delackAt time.Time // zero = no delayed ACK pending
	rxHigh   uint16    // highest DATA seq accepted this epoch (delayed-ACK seq field)
	rxSeen   uint8     // 1 once any DATA was accepted this epoch
	posts    map[uint32]*rxMsg
	partial  map[uint32]*rxMsg
	incoming chan Message

	stats Stats
}

// NewSession creates a Session that transmits with send.
func NewSession(cfg Config, send func([]byte) error) *Session {
	if cfg.MaxPayload <= 0 {
		cfg.MaxPayload = defaultMaxPayload
	}
	if cfg.MaxPayload < 64 {
		cfg.MaxPayload = 64
	}
	if cfg.DeadPeer <= 0 {
		cfg.DeadPeer = defaultDeadPeer
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	s := &Session{
		cfg:      cfg,
		send:     send,
		now:      cfg.Now,
		stop:     make(chan struct{}),
		posts:    map[uint32]*rxMsg{},
		incoming: make(chan Message, incomingQueue),
	}
	s.maxPayload.Store(int32(cfg.MaxPayload))
	s.resetLocked(nil, cfg.Epoch)
	s.timer = time.AfterFunc(time.Hour, s.onTimer)
	s.timer.Stop()
	return s
}

// Incoming delivers complete messages for which no buffer was posted (only
// with Config.DeliverUnposted). It is never closed: consumers must also
// select on Done(). While it is full, DATA that would complete another
// message is dropped un-ACKed (the peer retransmits), so OnPacket and ACK
// processing never block on a slow consumer.
func (s *Session) Incoming() <-chan Message { return s.incoming }

// Done is closed by Close. Incoming() consumers select on it to stop.
func (s *Session) Done() <-chan struct{} { return s.stop }

// Stats returns a snapshot of the counters.
func (s *Session) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.stats
	if s.rto.has {
		st.SRTT = s.rto.srtt
	}
	st.RTO = s.rto.get()
	return st
}

// SendMessage sends one message and returns when every packet has been
// ACKed. It returns ErrDeadPeer when DeadPeer passes with nothing newly
// ACKed; the Session then refuses sends until Reset. If ctx ends first,
// SendMessage returns ctx.Err() but the message keeps being transmitted
// (abandoning sequenced packets would leave a permanent hole). The Session
// copies data; the caller may reuse it once SendMessage returns.
func (s *Session) SendMessage(ctx context.Context, requestID uint32, appHdr, data []byte) error {
	done := s.SendMessageAsync(requestID, appHdr, data)
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SendMessageAsync queues one message and returns at once. The message is
// in the send queue when it returns, so messages queued by one goroutine
// are transmitted in call order. The channel receives exactly one result,
// as SendMessage would return it (nil once every packet is ACKed). data is
// copied before SendMessageAsync returns.
func (s *Session) SendMessageAsync(requestID uint32, appHdr, data []byte) <-chan error {
	done := make(chan error, 1)
	switch {
	case len(appHdr)%4 != 0 || len(appHdr) > 60:
		done <- ErrBadHeader
		return done
	case requestID > MaxRequestID:
		done <- ErrBadRequest
		return done
	case len(data) > MaxMessage:
		done <- ErrTooLarge
		return done
	}
	m := &txMsg{pkts: s.segment(requestID, appHdr, data), done: done}
	m.remaining = len(m.pkts)

	s.mu.Lock()
	switch {
	case s.closed:
		s.mu.Unlock()
		done <- ErrClosed
		return done
	case s.dead:
		s.mu.Unlock()
		done <- ErrDeadPeer
		return done
	}
	now := s.now()
	if !s.busy() {
		s.lastProgress = now
	}
	s.queue = append(s.queue, m)
	var out [][]byte
	s.pump(now, &out)
	s.arm(now)
	s.unlockAndFlush(out)
	return done
}

// SetMaxPayload changes the data bytes per packet (including the app
// header) for messages queued from now on, e.g. when a HELLO negotiates a
// new path MTU. Values below 64 are raised to 64.
func (s *Session) SetMaxPayload(n int) {
	if n < 64 {
		n = 64
	}
	s.maxPayload.Store(int32(n))
}

// MaxPayload returns the current data bytes per packet.
func (s *Session) MaxPayload() int { return int(s.maxPayload.Load()) }

func (s *Session) segment(id uint32, hdr, data []byte) [][]byte {
	var pkts [][]byte
	off := 0
	for first := true; first || off < len(data); first = false {
		n := s.MaxPayload()
		if first {
			n -= len(hdr)
		}
		if n > len(data)-off {
			n = len(data) - off
		}
		d := Data{RequestID: id, Offset: uint32(off), Payload: data[off : off+n]}
		if first {
			d.Flags |= FlagFIRST
			d.AppHdr = hdr
		}
		if off+n == len(data) {
			d.Flags |= FlagFIN
		}
		pkts = append(pkts, MarshalData(d))
		off += n
	}
	return pkts
}

// PostRecv posts buffers for the message (normally the reply) carrying
// requestID. Data lands directly in buf, the app header in appHdr. The
// channel receives exactly one result. Posting the same requestID again
// replaces the earlier post: its channel receives ErrReplaced, and any of
// its packets already received are lost (the message cannot complete; post
// before sending the request, and once). Posts
// survive Reset (their progress is cleared) so a resumed request can be
// re-issued into the same buffer.
func (s *Session) PostRecv(requestID uint32, buf []byte, appHdr []byte) <-chan RecvResult {
	ch := make(chan RecvResult, 1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		ch <- RecvResult{Err: ErrClosed}
		return ch
	}
	if requestID > MaxRequestID {
		ch <- RecvResult{Err: ErrBadRequest}
		return ch
	}
	if old := s.posts[requestID]; old != nil {
		old.ch <- RecvResult{Err: ErrReplaced}
	}
	m := &rxMsg{id: requestID, posted: true, ch: ch, buf: buf, hdr: appHdr}
	m.resetProgress()
	s.posts[requestID] = m
	return ch
}

// CancelRecv withdraws the post for requestID, if any: its channel receives
// ErrCanceled and later DATA for requestID is treated as unposted. Used
// when a request is abandoned (e.g. the server lost the session).
func (s *Session) CancelRecv(requestID uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.posts[requestID]; m != nil {
		m.ch <- RecvResult{Err: ErrCanceled}
		delete(s.posts, requestID)
	}
}

// Reset clears sequence state in both directions and adopts epoch, as on
// HELLO (the client picks the epoch: previous+1 mod 256). DATA and ACKs
// carrying any other epoch are dropped from then on. Messages
// being sent fail with ErrReset; partially received incoming messages are
// discarded; posted buffers are kept with their progress cleared. RTT
// estimates are kept, backoff is cleared. A dead Session becomes usable.
func (s *Session) Reset(epoch uint8) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.resetLocked(ErrReset, epoch)
	s.arm(s.now())
}

func (s *Session) resetLocked(err error, epoch uint8) {
	s.failAll(err)
	s.epoch = epoch
	s.nextSeq, s.una = 1, 1
	s.peerRwnd = MaxWindow
	s.rto.shift = 0
	s.rackSent, s.lastLoss = time.Time{}, time.Time{}
	s.lastAckAt, s.ackCum, s.ackHoles = time.Time{}, 0, false
	s.paceLast, s.paceAt = time.Time{}, time.Time{}
	for _, p := range s.rtxq {
		p.queued = false
	}
	s.rtxq = nil
	s.dead = false
	s.rx = rxSeq{}
	s.unacked, s.delackAt = 0, time.Time{}
	s.rxHigh, s.rxSeen = 0, 0
	s.partial = map[uint32]*rxMsg{}
	for _, m := range s.posts {
		m.resetProgress()
	}
}

// Close stops timers and fails pending sends and posts with ErrClosed.
func (s *Session) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	s.failAll(ErrClosed)
	for id, m := range s.posts {
		m.ch <- RecvResult{Err: ErrClosed}
		delete(s.posts, id)
	}
	s.timer.Stop()
	close(s.stop)
}

// failAll completes every queued or in-flight message with err and empties
// the transmit side (una = nextSeq).
func (s *Session) failAll(err error) {
	for seq := s.una; seq != s.nextSeq; seq = SeqAdd(seq, 1) {
		if p := s.ring[seq]; p != nil {
			s.finish(p.msg, err)
			s.ring[seq] = nil
		}
	}
	for _, m := range s.queue {
		s.finish(m, err)
	}
	s.queue = nil
	s.una = s.nextSeq
}

func (s *Session) finish(m *txMsg, err error) {
	if m.finished {
		return
	}
	m.finished = true
	m.done <- err
}

// OnPacket processes one received v2 DATA or ACK packet. Others are ignored.
func (s *Session) OnPacket(b []byte) {
	typ, seq, v, err := Parse(b)
	if err != nil {
		return
	}
	var out [][]byte
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	now := s.now()
	switch typ {
	case TypeData:
		if d := v.(Data); d.Epoch != s.epoch {
			s.stats.StaleEpoch++
		} else {
			s.onData(seq, d, now, &out)
		}
	case TypeAck:
		if a := v.(Ack); a.Epoch != s.epoch {
			s.stats.StaleEpoch++
		} else {
			s.onAck(a, now, &out)
		}
	}
	s.pump(now, &out)
	s.arm(now)
	s.unlockAndFlush(out)
}

// unlockAndFlush releases s.mu and transmits out. sendMu is taken before
// s.mu is released, so batches from concurrent callers (ACK processing, the
// pacing/RTO timer, SendMessage) go out in the order they were produced and
// DATA leaves in sequence order; interleaved batches would look like
// reordering and trip dupThresh loss detection.
func (s *Session) unlockAndFlush(out [][]byte) {
	if len(out) == 0 {
		s.mu.Unlock()
		return
	}
	s.sendMu.Lock()
	s.mu.Unlock()
	var errs uint64
	for _, b := range out {
		if err := s.send(b); err != nil {
			errs++
		}
	}
	s.sendMu.Unlock()
	if errs > 0 {
		s.mu.Lock()
		s.stats.SendErrors += errs
		s.mu.Unlock()
	}
}

// ---- receive side ----

// onData never blocks: every reason not to accept a packet (no posted
// buffer on a client, oversize, too many partial messages, Incoming() full)
// drops it un-ACKed before its seq is marked, so the peer retransmits.
func (s *Session) onData(seq uint16, d Data, now time.Time, out *[][]byte) {
	switch s.rx.check(seq) {
	case rxDup:
		s.stats.DupData++
		s.ackNow(seq, out) // our ACK was probably lost
		return
	case rxOutside:
		return
	}
	if int(d.Offset)+len(d.Payload) > MaxMessage {
		s.stats.DroppedOversize++
		return
	}
	m := s.posts[d.RequestID]
	if m == nil {
		m = s.partial[d.RequestID]
		if m == nil {
			if !s.cfg.DeliverUnposted {
				// No buffer yet: leave the seq unreceived so the peer
				// retransmits it after the buffer is posted.
				s.stats.DroppedUnposted++
				return
			}
			if len(s.partial) >= maxPartial {
				s.stats.DroppedPartialCap++
				return
			}
			m = &rxMsg{id: d.RequestID}
			m.resetProgress()
			s.partial[d.RequestID] = m
		}
	}
	if !m.posted && m.wouldComplete(d) && len(s.incoming) == cap(s.incoming) {
		s.stats.DroppedIncomingFull++
		return
	}
	m.place(d)
	inOrder := seq == SeqAdd(s.rx.cum, 1)
	s.rx.mark(seq)
	if s.rxSeen == 0 || SeqLess(s.rxHigh, seq) {
		s.rxHigh = seq
	}
	s.rxSeen = 1
	s.unacked++

	if m.complete() {
		if m.posted {
			delete(s.posts, m.id)
			n := m.end
			if n > len(m.buf) {
				n = len(m.buf) // ErrShortBuffer already recorded
			}
			m.ch <- RecvResult{N: n, HdrN: m.hdrN, Err: m.err}
		} else {
			delete(s.partial, m.id)
			// Cannot block: capacity was checked above, sends only happen
			// under s.mu, and consumers only free slots.
			s.incoming <- Message{RequestID: m.id, AppHdr: m.hdr, Data: m.buf[:m.end]}
		}
	}

	// ACK policy: every ackEvery packets, on FIN, immediately on any gap
	// (out-of-order arrival or holes still open), else within ackDelay.
	if s.unacked >= ackEvery || d.Flags&FlagFIN != 0 || !inOrder || s.rx.ooo > 0 {
		s.ackNow(seq, out)
	} else if s.delackAt.IsZero() {
		s.delackAt = now.Add(ackDelay)
	}
}

// ackNow sends an ACK whose seq field is trig, the DATA packet that
// triggered it (R9); delayed ACKs pass the highest seq received.
func (s *Session) ackNow(trig uint16, out *[][]byte) {
	lo, hi := s.rx.sack()
	*out = append(*out, MarshalAck(Ack{Seq: trig, Cum: s.rx.cum, Rwnd: MaxWindow, SackLo: lo, SackHi: hi, Epoch: s.epoch}))
	s.unacked, s.delackAt = 0, time.Time{}
	s.stats.AcksSent++
}

// ---- transmit side ----

func (s *Session) span() int { return int((s.nextSeq - s.una) & seqMask) }

func (s *Session) busy() bool { return s.span() > 0 || len(s.queue) > 0 }

func (s *Session) window() int {
	w := defaultWindow
	if s.cfg.CC != nil {
		w = s.cfg.CC.Window()
	}
	if w > MaxWindow {
		w = MaxWindow
	}
	if w > s.peerRwnd {
		w = s.peerRwnd
	}
	if w < 1 {
		w = 1
	}
	return w
}

func (s *Session) pacingRate() float64 {
	var r float64
	if s.cfg.CC != nil {
		r = s.cfg.CC.PacingRate()
	}
	if r <= 0 && s.cfg.MaxBurst > 0 {
		r = float64(s.cfg.MaxBurst) / paceBurst.Seconds()
	}
	return r
}

// refill adds tokens for the time since the last refill at rate and caps
// the bucket. An unpaced or not yet started bucket is full.
func (s *Session) refill(now time.Time, rate float64) {
	if rate <= 0 {
		s.paceLast = time.Time{}
		return
	}
	burst := math.Max(paceMinBurst, rate*paceBurst.Seconds())
	if mb := float64(s.cfg.MaxBurst); mb > 0 && burst > mb {
		burst = math.Max(paceMinBurst, mb)
	}
	if s.paceLast.IsZero() {
		s.paceTokens = burst
	} else if d := now.Sub(s.paceLast); d > 0 {
		s.paceTokens += rate * d.Seconds()
	}
	if s.paceTokens > burst {
		s.paceTokens = burst
	}
	s.paceLast = now
}

// paceWait is how long until the bucket holds a token (>= paceMinSleep).
func (s *Session) paceWait(rate float64) time.Duration {
	wait := time.Duration((1 - s.paceTokens) / rate * float64(time.Second))
	if wait < paceMinSleep {
		wait = paceMinSleep
	}
	return wait
}

// pump sequences and transmits queued packets while the window and the
// pacer allow. When the pacer blocks it sets paceAt for arm.
func (s *Session) pump(now time.Time, out *[][]byte) {
	s.paceAt = time.Time{}
	if s.dead {
		return
	}
	rate := s.pacingRate()
	s.refill(now, rate)
	for len(s.rtxq) > 0 {
		p := s.rtxq[0]
		if p.acked { // reported received while waiting
			p.queued = false
			s.rtxq[0] = nil
			s.rtxq = s.rtxq[1:]
			continue
		}
		// A queued retransmission waits for a token, but never longer than
		// an RTO: past that it goes out regardless (the bucket goes negative).
		if rate > 0 && s.paceTokens < 1 {
			if late := p.queuedAt.Add(s.rto.get()); now.Before(late) {
				at := now.Add(s.paceWait(rate))
				if late.Before(at) {
					at = late
				}
				s.paceAt = at
				return
			}
		}
		s.rtxq[0] = nil
		s.rtxq = s.rtxq[1:]
		s.resend(p, now, out) // draws the token
	}
	for len(s.queue) > 0 && s.span() < s.window() {
		if rate > 0 {
			if s.paceTokens < 1 {
				s.paceAt = now.Add(s.paceWait(rate))
				break
			}
			s.paceTokens--
		}
		m := s.queue[0]
		b := m.pkts[m.next]
		m.pkts[m.next] = nil
		m.next++
		if m.next == len(m.pkts) {
			s.queue[0] = nil
			s.queue = s.queue[1:]
		}
		seq := s.nextSeq
		s.nextSeq = SeqAdd(seq, 1)
		le.PutUint16(b, base(TypeData, seq))
		b[5] = s.epoch // high byte of request_id|epoch: patched here so a Reset between segment and pump cannot leak an old epoch
		s.ring[seq] = &txPkt{b: b, msg: m, firstSent: now, lastSent: now}
		*out = append(*out, b)
		s.stats.DataSent++
		if ds, ok := s.cfg.CC.(DeliverySampler); ok {
			ds.OnSent(1)
		}
	}
}

// retransmit resends p: at once when unpaced, else via rtxq, which pump
// drains ahead of new DATA at the pacing rate (a burst of losses resent in
// one burst would overflow the same bottleneck queue again).
func (s *Session) retransmit(p *txPkt, now time.Time, out *[][]byte) {
	if p.queued {
		return
	}
	if ds, ok := s.cfg.CC.(DeliverySampler); ok && !p.retx {
		ds.OnLost(1) // first loss of this packet only
	}
	p.retx = true
	if s.pacingRate() > 0 {
		p.queued, p.queuedAt = true, now
		s.rtxq = append(s.rtxq, p)
		return
	}
	s.resend(p, now, out)
}

func (s *Session) resend(p *txPkt, now time.Time, out *[][]byte) {
	p.queued = false
	p.lastSent = now
	if !s.paceLast.IsZero() {
		s.paceTokens--
	}
	*out = append(*out, p.b)
	s.stats.Retransmits++
	if ds, ok := s.cfg.CC.(DeliverySampler); ok {
		ds.OnSent(1)
	}
}

func (s *Session) onAck(a Ack, now time.Time, out *[][]byte) {
	s.stats.AcksRecv++
	s.peerRwnd = int(a.Rwnd)
	s.lastAckAt = now
	prevCum := s.ackCum
	if SeqLess(s.ackCum, a.Cum) {
		s.ackCum = a.Cum
	}
	// Holes: SACK bits, or a trigger seq other than cum (64+ consecutive
	// losses leave the bitmap empty while packets beyond it arrive).
	holes := a.SackLo|a.SackHi != 0 || a.Seq != a.Cum
	prevHoles := s.ackHoles
	s.ackHoles = holes
	span := s.span()
	if span == 0 {
		return
	}
	// Packets past prevCum+64 could not have been reported before: when this
	// ACK first reports them (cum jumped over a filled hole), they may have
	// arrived long ago, so they give no RTT sample. The packet named by the
	// ACK's seq field (R9) just arrived, wherever it is.
	freshEnd := SeqAdd(prevCum, 65)
	newly := 0
	var rtt time.Duration
	var newest time.Time
	ack := func(seq uint16) {
		p := s.ring[seq]
		if p == nil || p.acked {
			return
		}
		p.acked = true
		newly++
		if !p.retx { // Karn: only never-retransmitted packets give samples
			if (SeqLess(seq, freshEnd) || seq == a.Seq) && (p.firstSent.After(newest) || newest.IsZero()) {
				newest, rtt = p.firstSent, now.Sub(p.firstSent)
			}
			if p.lastSent.After(s.rackSent) {
				s.rackSent = p.lastSent
			}
		}
		if p.msg.remaining--; p.msg.remaining == 0 {
			s.finish(p.msg, nil)
		}
	}
	inFlight := func(seq uint16) bool { return int((seq-s.una)&seqMask) < span }
	// R9: the peer has seen a.Seq, even if it lies beyond cum+64. Trigger
	// seq 0 is ignored: it also means "no DATA yet", and after a wrap DATA
	// seq 0 may be in flight unreceived.
	if a.Seq != 0 && inFlight(a.Seq) {
		ack(a.Seq)
	}

	// Cumulative part: valid when cum+1 lies in [una, nextSeq].
	if d := int((a.Cum + 1 - s.una) & seqMask); d <= span {
		for i := 0; i < d; i++ {
			ack(SeqAdd(s.una, i))
		}
	}
	// Selective part.
	for i := 0; i < 64; i++ {
		var bit bool
		if i < 32 {
			bit = a.SackLo&(1<<i) != 0
		} else {
			bit = a.SackHi&(1<<(i-32)) != 0
		}
		if seq := SeqAdd(a.Cum, 1+i); bit && inFlight(seq) {
			ack(seq)
		}
	}
	for s.una != s.nextSeq && s.ring[s.una] != nil && s.ring[s.una].acked {
		s.ring[s.una] = nil
		s.una = SeqAdd(s.una, 1)
	}
	if newly > 0 {
		s.lastProgress = now
		if !newest.IsZero() {
			s.rto.sample(rtt)
		} else {
			rtt = 0
		}
		if s.cfg.CC != nil {
			s.cfg.CC.OnAck(newly, rtt)
		}
	}
	if ds, ok := s.cfg.CC.(DeliverySampler); ok {
		// While the peer has holes it ACKs every arriving DATA packet at
		// once (wire spec ACK policy), so each such ACK - including the one
		// that fills the last hole - stands for exactly one arrival; newly
		// would count packets that arrived long ago but were beyond the
		// 64-packet SACK range. Without holes, newly is exact.
		d := newly
		if holes || prevHoles {
			d = 1
		}
		ds.OnDelivered(d, len(s.queue) == 0)
	}
	s.detectLoss(now, out)
	if ds, ok := s.cfg.CC.(DeliverySampler); ok && s.span() == 0 {
		ds.OnIdle()
	}
}

// detectLoss retransmits holes the peer's ACKs show (SACK bits up to cum+64,
// plus each ACK's seq field anywhere in the span, R9). An unacked packet is
// lost when a packet sent more than
// reoWnd after it has been ACKed (RACK), or, if it was never retransmitted,
// when at least dupThresh packets above it are SACKed (RFC 6675-style). The
// packet rule matters at high rates: the 64 packets the SACK can show may
// all have been sent within reoWnd (SRTT/4) of the hole, so RACK alone would
// leave every hole to the RTO. Because a retransmission refreshes lastSent
// and disables the packet rule, each hole is resent at most once per round
// trip by SACK; a lost retransmission is found by RACK or the RTO.
func (s *Session) detectLoss(now time.Time, out *[][]byte) {
	if s.rackSent.IsZero() || s.span() == 0 {
		return
	}
	reo := s.rto.srtt / 4
	if reo < minReoWnd {
		reo = minReoWnd
	}
	// The whole span: with the ACK seq field (R9) packets beyond cum+64 are
	// individually known to be received, so holes there are found by the
	// same rules instead of one RTT after cum reaches them.
	limit := s.span()
	lost := false
	sacked := 0
	for i := limit - 1; i >= 0; i-- {
		p := s.ring[SeqAdd(s.una, i)]
		switch {
		case p == nil:
		case p.acked:
			sacked++
		case p.queued:
		case (!p.retx && sacked >= dupThresh) || s.rackSent.Sub(p.lastSent) > reo:
			s.retransmit(p, now, out)
			lost = true
		}
	}
	if lost && (s.lastLoss.IsZero() || now.Sub(s.lastLoss) >= s.rto.srtt) {
		s.lastLoss = now
		if s.cfg.CC != nil {
			s.cfg.CC.OnLoss()
		}
	}
}

// ---- timer ----

// arm re-arms the single timer to the earliest of: delayed ACK, the
// earliest packet RTO expiry, the dead-peer deadline.
func (s *Session) arm(now time.Time) {
	var next time.Time
	consider := func(t time.Time) {
		if !t.IsZero() && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	consider(s.delackAt)
	if len(s.queue) > 0 || len(s.rtxq) > 0 {
		consider(s.paceAt)
	}
	if s.busy() && !s.dead {
		consider(s.lastProgress.Add(s.cfg.DeadPeer))
		consider(s.rtoDeadline())
	}
	if next.IsZero() {
		s.timer.Stop()
		return
	}
	d := next.Sub(now)
	if d < 0 {
		d = 0
	}
	s.timer.Reset(d)
}

func (s *Session) onTimer() {
	var out [][]byte
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	now := s.now()
	if !s.delackAt.IsZero() && !now.Before(s.delackAt) {
		s.ackNow(s.rxHigh, &out)
	}
	if s.busy() && !s.dead {
		if now.Sub(s.lastProgress) >= s.cfg.DeadPeer {
			// Keep the receive side and posted buffers: the session is
			// resumable via HELLO (Reset) and request re-issue.
			s.dead = true
			s.failAll(ErrDeadPeer)
		} else {
			s.onRTO(now, &out)
		}
	}
	s.pump(now, &out)
	s.arm(now)
	s.unlockAndFlush(out)
}

// visible is how many packets from una lie inside the range the peer's SACK
// can report (up to ackCum+64; at least una itself). The peer cannot tell
// us about packets beyond it: while it keeps ACKing, they are probably
// received, and become visible (or are cumulatively ACKed) as cum advances.
func (s *Session) visible() int {
	v := int((SeqAdd(s.ackCum, 65) - s.una) & seqMask)
	if v >= 2048 || v < 1 { // ackCum behind una: only una is known to be missing
		v = 1
	}
	return v
}

// rtoDeadline is when the retransmission timer expires: one RTO after the
// later of the oldest unacked packet's (re)transmission and the last ACK
// that acknowledged new data (RFC 6298 5.3: restart the timer on progress).
// Anchoring on progress keeps a tight RTO from firing while ACKs are still
// arriving for an ACK-clocked window. Packets beyond the SACK-visible range
// are only resent by the RTO if no ACK at all has arrived since they were
// sent, and the ACK clock has then been silent for an RTO (an outage): any
// later ACK says the peer was receiving, so they are almost all there, and
// resending them on every stall of cum (each lost packet holds cum for at
// least an RTT) would retransmit most of a large window spuriously. They
// need no timer otherwise: una is always visible, and once it is repaired
// cum advances and reveals them. Zero when nothing is unacked.
func (s *Session) rtoDeadline() time.Time {
	var oldV, oldI time.Time
	vis := s.visible()
	i := 0
	for seq := s.una; seq != s.nextSeq; seq, i = SeqAdd(seq, 1), i+1 {
		p := s.ring[seq]
		if p == nil || p.acked || p.queued { // queued: the pacer's timer covers it
			continue
		}
		if i < vis {
			if oldV.IsZero() || p.lastSent.Before(oldV) {
				oldV = p.lastSent
			}
		} else if !s.lastAckAt.After(p.lastSent) && (oldI.IsZero() || p.lastSent.Before(oldI)) {
			oldI = p.lastSent
		}
	}
	r := s.rto.get()
	var dl time.Time
	if !oldV.IsZero() {
		dl = later(oldV, s.lastProgress).Add(r)
	}
	if !oldI.IsZero() {
		if d := later(later(oldI, s.lastProgress), s.lastAckAt).Add(r); dl.IsZero() || d.Before(dl) {
			dl = d
		}
	}
	return dl
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// onRTO handles the retransmission timer: back the RTO off once and resend
// every unacked packet whose own RTO has expired (normally the whole
// stalled window, which then stays together under backoff), except
// packets beyond the SACK-visible range that the peer has ACKed past (see
// rtoDeadline).
func (s *Session) onRTO(now time.Time, out *[][]byte) {
	dl := s.rtoDeadline()
	if dl.IsZero() || now.Before(dl) {
		return
	}
	r := s.rto.get()
	s.stats.Timeouts++
	s.rto.backoff()
	if g := s.rto.get(); g > s.stats.MaxRTO {
		s.stats.MaxRTO = g
	}
	vis := s.visible()
	ackSilent := now.Sub(s.lastAckAt) >= r
	i := 0
	for seq := s.una; seq != s.nextSeq; seq, i = SeqAdd(seq, 1), i+1 {
		if p := s.ring[seq]; p != nil && !p.acked && !p.queued && now.Sub(p.lastSent) >= r &&
			(i < vis || (ackSilent && !s.lastAckAt.After(p.lastSent))) {
			s.retransmit(p, now, out)
		}
	}
	s.lastLoss = now
	if s.cfg.CC != nil {
		s.cfg.CC.OnLoss()
	}
}
