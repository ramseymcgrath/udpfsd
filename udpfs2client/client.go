// Package udpfs2client is a reference UDPFS client over UDPRDMA v2. It is
// how the v2 server is tested before the PS2 client exists, and it follows
// the client rules of the wire spec: a random first epoch and previous+1
// on every HELLO, the reply buffer posted before the request is sent,
// 24-bit request_ids unique among in-flight requests, at most one mutating
// request outstanding (R13; reads pipeline freely), and after a resume
// (stall, Rebind) every outstanding request is re-issued byte-identical
// with its original request_id, in request order. If the server answers a
// resume with resumed=0 the session is lost: outstanding requests fail
// with ErrSessionLost and are never re-issued (R14).
package udpfs2client

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pcm720/udpfsd/udpfs"
	"github.com/pcm720/udpfsd/udprdma2"
)

// Options tune a Client. Zero values take the defaults noted.
type Options struct {
	LocalAddr string // local UDP address; default "0.0.0.0:0"
	// MaxPayload fixes the payload; 0 probes 1408, 1280, then 1152 and
	// uses the largest the server answers.
	MaxPayload int
	// StallTimeout: with requests outstanding and nothing received from
	// the server for this long, the client re-HELLOs (resume) and
	// re-issues them. Default (the wire spec rule) min(4 × RTO, 3 s),
	// using the transport's current RTO.
	StallTimeout time.Duration
	// UnsafePipelineMutating lets mutating requests overlap, breaking R13.
	// Tests only (to check the server notices a non-conforming client).
	UnsafePipelineMutating bool
	// HelloInterval between HELLO retransmissions; default 300 ms.
	HelloInterval time.Duration
	// DialTimeout bounds Dial; default 10 s.
	DialTimeout time.Duration
	// DeadPeer for the client's transport; default 60 s. Requests are
	// re-issued after a resume either way.
	DeadPeer time.Duration
	// Key, when set (udprdma2.AuthKeyLen bytes), signs every HELLO as
	// Device, for a server that requires keys.
	Key    []byte
	Device udprdma2.DeviceID
}

// Handle is a server file handle.
type Handle int32

// ReadResult is the outcome of ReadAsync.
type ReadResult struct {
	Data []byte
	Err  error
}

// Stats are client counters.
type Stats struct {
	Resumes  uint64 // HELLO exchanges after the first
	Reissued uint64 // re-issued requests the server acknowledged receiving
	// SessionsLost counts resumes answered with resumed=0.
	SessionsLost uint64
}

// ErrClosed is returned for requests on a closed Client.
var ErrClosed = errors.New("udpfs2client: closed")

// ErrSessionLost is returned for requests outstanding when the server
// answered a resume with resumed=0 (it no longer had the session), and for
// handles opened in the lost session.
var ErrSessionLost = errors.New("udpfs2client: server lost the session")

// NewSessionID returns a random 32-bit session id. The wire spec requires
// a fresh random id per boot: two clients with the same id would take over
// each other's session, handles and dedupe ring.
func NewSessionID() uint32 {
	var b [4]byte
	if _, err := crand.Read(b[:]); err != nil {
		panic(err)
	}
	return binary.LittleEndian.Uint32(b[:])
}

var probeSizes = []int{1408, 1280, 1152}

type call struct {
	id       uint32
	hdr      []byte
	data     []byte
	replyBuf []byte
	replyHdr []byte
	res      <-chan udprdma2.RecvResult
	sends    int  // send attempts started
	lost     bool // failed by session loss
}

// Client is a v2 UDPFS client session.
type Client struct {
	opts      Options
	sessionID uint32
	discAddr  *net.UDPAddr

	conn     atomic.Pointer[net.UDPConn]
	dataAddr atomic.Pointer[net.UDPAddr]
	sess     *udprdma2.Session // set in Dial before any request
	sessP    atomic.Pointer[udprdma2.Session]
	lastRx   atomic.Int64

	resumeMu  sync.Mutex // one Resume at a time
	helloMu   sync.Mutex // one HELLO exchange at a time
	mu        sync.Mutex
	epoch     uint8
	payload   int
	lastHello []byte
	helloAck  chan helloAck
	resumed   bool
	nextID    uint32
	calls     map[uint32]*call
	gone      map[Handle]struct{} // handles of a lost session
	handles   map[Handle]struct{} // handles opened in this session
	mutMu     sync.Mutex          // R13: one mutating request at a time

	stats  struct{ resumes, reissued, lost atomic.Uint64 }
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type helloAck struct {
	h      udprdma2.Hello
	pktLen int
}

// Dial opens a session with the server whose discovery socket is at
// serverAddr. sessionID identifies the session across rebinds; use
// NewSessionID (random per boot) outside tests.
func Dial(serverAddr string, sessionID uint32, opts Options) (*Client, error) {
	if opts.LocalAddr == "" {
		opts.LocalAddr = "0.0.0.0:0"
	}
	if opts.HelloInterval <= 0 {
		opts.HelloInterval = 300 * time.Millisecond
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = 10 * time.Second
	}
	if opts.DeadPeer <= 0 {
		opts.DeadPeer = 60 * time.Second
	}
	if opts.Key != nil && len(opts.Key) != udprdma2.AuthKeyLen {
		return nil, fmt.Errorf("udpfs2client: key must be %d bytes", udprdma2.AuthKeyLen)
	}
	da, err := net.ResolveUDPAddr("udp4", serverAddr)
	if err != nil {
		return nil, err
	}
	c := &Client{
		opts:      opts,
		sessionID: sessionID,
		discAddr:  da,
		epoch:     uint8(rand.Intn(256)),
		helloAck:  make(chan helloAck, 16),
		nextID:    1,
		calls:     map[uint32]*call{},
		gone:      map[Handle]struct{}{},
		handles:   map[Handle]struct{}{},
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	conn, err := listen(opts.LocalAddr)
	if err != nil {
		return nil, err
	}
	c.conn.Store(conn)
	c.wg.Add(1)
	go c.readLoop(conn)

	sizes := probeSizes
	if opts.MaxPayload > 0 {
		sizes = []int{opts.MaxPayload}
	}
	payload, ack, err := c.probe(sizes, opts.DialTimeout)
	if err != nil {
		c.Close()
		return nil, err
	}
	c.payload = payload
	c.epoch = ack.Epoch
	c.resumed = false // probes after the first may see their own session
	c.sess = udprdma2.NewSession(udprdma2.Config{
		MaxPayload: payload,
		DeadPeer:   opts.DeadPeer,
		Epoch:      c.epoch,
	}, c.sendPkt)
	c.sessP.Store(c.sess)
	c.wg.Add(1)
	go c.supervise()
	return c, nil
}

func listen(addr string) (*net.UDPConn, error) {
	a, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp4", a)
	if err != nil {
		return nil, err
	}
	conn.SetReadBuffer(4 << 20)
	return conn, nil
}

func (c *Client) sendPkt(b []byte) error {
	a := c.dataAddr.Load()
	if a == nil {
		return nil
	}
	_, err := c.conn.Load().WriteToUDP(b, a)
	return err
}

func (c *Client) readLoop(conn *net.UDPConn) {
	defer c.wg.Done()
	buf := make([]byte, 65536)
	for {
		n, from, err := conn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if conn != c.conn.Load() {
			continue // stale socket after Rebind
		}
		b := buf[:n]
		if len(b) < 2 {
			continue
		}
		switch b[0] & 0xF {
		case udprdma2.TypeHelloAck:
			typ, _, v, err := udprdma2.Parse(b)
			if err != nil || typ != udprdma2.TypeHelloAck {
				continue
			}
			h := v.(udprdma2.Hello)
			if h.SessionID != c.sessionID {
				continue
			}
			a := *from
			c.dataAddr.Store(&a)
			select {
			case c.helloAck <- helloAck{h, len(b)}:
			default:
			}
		case udprdma2.TypeData, udprdma2.TypeAck:
			c.lastRx.Store(time.Now().UnixNano())
			if s := c.sessP.Load(); s != nil {
				s.OnPacket(b)
			}
		}
	}
}

func (c *Client) hello(payload int, epoch uint8) []byte {
	b := c.helloUnsigned(payload, epoch)
	if c.opts.Key != nil {
		// Dial checked the key length; the padding always has room.
		udprdma2.SignHello(b, c.opts.Key, c.opts.Device)
	}
	return b
}

func (c *Client) helloUnsigned(payload int, epoch uint8) []byte {
	return udprdma2.MarshalHello(udprdma2.Hello{
		ServiceID:  udprdma2.ServiceID,
		Version:    udprdma2.Version,
		SessionID:  c.sessionID,
		MaxPayload: uint16(payload),
		Epoch:      epoch,
		PadLen:     uint32(payload - 8), // UDP payload = 14 + P
	})
}

func (c *Client) drainAcks() {
	for {
		select {
		case <-c.helloAck:
		default:
			return
		}
	}
}

func (c *Client) sendHello(b []byte) {
	c.mu.Lock()
	c.lastHello = b
	c.mu.Unlock()
	conn := c.conn.Load()
	if a := c.dataAddr.Load(); a != nil {
		// Resume: unicast to the data socket; the discovery socket also
		// answers in case the server restarted on a different data port.
		conn.WriteToUDP(b, a)
	}
	conn.WriteToUDP(b, c.discAddr)
}

// validAck checks a HELLO_ACK answers a probe of payload p: echoed size,
// and padded to 14 + p so the downlink carried a full-size packet.
func validAck(a helloAck, p int) bool {
	return int(a.h.MaxPayload) == p && a.pktLen >= udprdma2.DataHdrLen+p
}

// probe finds the payload (wire spec, "UDPFS over v2"): probes go out one
// at a time in descending size order, each a fresh HELLO with the next
// epoch, until one is answered; after the first answer the client stops
// probing and, unless the answer is for the newest probe sent, waits one
// HelloInterval for its answer too; it adopts the
// answered probe with the newest epoch, which is also the HELLO the server
// answered last (the server keeps the payload of the most recent HELLO it
// answered).
func (c *Client) probe(sizes []int, timeout time.Duration) (int, udprdma2.Hello, error) {
	c.helloMu.Lock()
	defer c.helloMu.Unlock()
	c.drainAcks()
	deadline := time.After(timeout)
	sent := map[uint8]int{}
	epoch := c.epoch
	var best *udprdma2.Hello
	var settle <-chan time.Time
	for i := 0; ; i++ {
		if best == nil {
			if i > 0 {
				epoch++
			}
			p := sizes[i%len(sizes)]
			sent[epoch] = p
			c.sendHello(c.hello(p, epoch))
		}
		interval := time.After(c.opts.HelloInterval)
	wait:
		for {
			select {
			case a := <-c.helloAck:
				p, ok := sent[a.h.Epoch]
				if !ok || !validAck(a, p) {
					continue
				}
				if best == nil || int8(a.h.Epoch-best.Epoch) > 0 {
					h := a.h
					best = &h
				}
				if best.Epoch == epoch {
					// The newest probe sent was answered: no later one can be.
					return int(best.MaxPayload), *best, nil
				}
				if settle == nil {
					settle = time.After(c.opts.HelloInterval)
				}
			case <-settle:
				// A later probe may have reached the server (only its
				// answer was lost), leaving the server ahead of best: a
				// request sent in best's epoch would be dropped. Confirm
				// with one more HELLO past every probe (payload best's);
				// the session is still fresh, so this is no resume.
				// Bounded by the remaining dial deadline.
				ack, _, err := c.exchangeLocked(int(best.MaxPayload), epoch, false, deadline)
				if err != nil {
					return 0, udprdma2.Hello{}, err
				}
				return int(ack.MaxPayload), ack, nil
			case <-interval:
				break wait
			case <-deadline:
				return 0, udprdma2.Hello{}, fmt.Errorf("udpfs2client: no HELLO_ACK from %s", c.discAddr)
			case <-c.ctx.Done():
				return 0, udprdma2.Hello{}, ErrClosed
			}
		}
	}
}

// handshake repeats one HELLO (payload p, epoch) every HelloInterval until
// it is answered.
// resumeStep and resumeMaxAdvance bound an unanswered resume (wire spec,
// "UDPFS over v2"): the first resume HELLO uses adopted + 1; every
// resumeStep without an answer the epoch advances by one, never past
// adopted + resumeMaxAdvance, so a server ahead of the client is overtaken
// without walking past the 127-epoch half window.
const (
	resumeStep       = 3 * time.Second
	resumeMaxAdvance = 8
)

// resumeEpoch is the epoch of a resume HELLO elapsed into an unanswered
// resume from the adopted epoch.
func resumeEpoch(adopted uint8, elapsed time.Duration) uint8 {
	steps := int(elapsed / resumeStep)
	if steps > resumeMaxAdvance-1 {
		steps = resumeMaxAdvance - 1
	}
	return adopted + 1 + uint8(steps)
}

// handshake runs a resume HELLO exchange from the adopted epoch: HELLO(p,
// resumeEpoch) every HelloInterval until answered. It returns the answer
// and its epoch.
func (c *Client) handshake(p int, adopted uint8) (udprdma2.Hello, uint8, error) {
	c.helloMu.Lock()
	defer c.helloMu.Unlock()
	return c.exchangeLocked(p, adopted, true, nil)
}

// exchangeLocked repeats HELLO(p, adopted + 1) every HelloInterval until
// that epoch is answered; with advance, the epoch follows resumeEpoch. A
// non-nil expire bounds it (nil: until answered or closed).
// c.helloMu held.
func (c *Client) exchangeLocked(p int, adopted uint8, advance bool, expire <-chan time.Time) (udprdma2.Hello, uint8, error) {
	c.drainAcks()
	start := time.Now()
	epoch := adopted + 1
	b := c.hello(p, epoch)
	tick := time.NewTicker(c.opts.HelloInterval)
	defer tick.Stop()
	c.sendHello(b)
	for {
		select {
		case a := <-c.helloAck:
			if a.h.Epoch == epoch && validAck(a, p) {
				return a.h, epoch, nil
			}
		case <-tick.C:
			if e := resumeEpoch(adopted, time.Since(start)); advance && e != epoch {
				epoch = e
				b = c.hello(p, epoch)
			}
			c.sendHello(b)
		case <-expire:
			return udprdma2.Hello{}, epoch, fmt.Errorf("udpfs2client: no HELLO_ACK from %s for the settle confirm", c.discAddr)
		case <-c.ctx.Done():
			return udprdma2.Hello{}, epoch, ErrClosed
		}
	}
}

// Resume performs a HELLO exchange with a new epoch (retrying until the
// server answers or the client is closed) and resets the transport. If the
// server still had the session (resumed=1), every outstanding request is
// re-issued, byte-identical, with its original request_id, in request
// order. If not (resumed=0: the server lost it, e.g. idle expiry or a
// restart), every outstanding request fails with ErrSessionLost, handles
// of the old session become invalid, and Resume returns ErrSessionLost.
func (c *Client) Resume() error {
	c.resumeMu.Lock()
	defer c.resumeMu.Unlock()
	c.mu.Lock()
	adopted, payload := c.epoch, c.payload
	c.mu.Unlock()
	ack, epoch, err := c.handshake(payload, adopted)
	if err != nil {
		return err
	}
	c.stats.resumes.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.epoch = epoch
	c.resumed = ack.Flags&1 != 0
	c.sess.Reset(epoch)
	c.lastRx.Store(time.Now().UnixNano())
	if !c.resumed {
		c.stats.lost.Add(1)
		for id, cl := range c.calls {
			cl.lost = true
			c.sess.CancelRecv(id)
		}
		for h := range c.handles {
			c.gone[h] = struct{}{}
		}
		c.handles = map[Handle]struct{}{}
		return ErrSessionLost
	}
	ids := make([]uint32, 0, len(c.calls))
	for id := range c.calls {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return idBefore(ids[i], ids[j]) })
	for _, id := range ids {
		c.startSend(c.calls[id]) // posts survive Reset; only re-send
	}
	return nil
}

// idBefore orders 24-bit request ids allocated by a wrapping counter.
func idBefore(a, b uint32) bool { return (b-a)&udprdma2.MaxRequestID < 1<<23 && a != b }

// Rebind moves the client to a new local address (as a NAT or network
// change would) and resumes the session from there.
func (c *Client) Rebind(newLocalAddr string) error {
	conn, err := listen(newLocalAddr)
	if err != nil {
		return err
	}
	old := c.conn.Swap(conn)
	c.wg.Add(1)
	go c.readLoop(conn)
	old.Close()
	return c.Resume()
}

// RepeatHello re-sends the last HELLO unchanged (same epoch), as a
// retransmitted or duplicated HELLO would arrive. The server must treat it
// as a no-op apart from re-acknowledging.
func (c *Client) RepeatHello() error {
	c.mu.Lock()
	b := c.lastHello
	c.mu.Unlock()
	a := c.dataAddr.Load()
	if b == nil || a == nil {
		return errors.New("udpfs2client: no HELLO sent yet")
	}
	_, err := c.conn.Load().WriteToUDP(b, a)
	return err
}

// LastHelloResumed reports the resumed flag of the latest HELLO_ACK.
func (c *Client) LastHelloResumed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.resumed
}

// Stats returns the client counters.
func (c *Client) Stats() Stats {
	return Stats{Resumes: c.stats.resumes.Load(), Reissued: c.stats.reissued.Load(), SessionsLost: c.stats.lost.Load()}
}

// stallTimeout is Options.StallTimeout, or the wire spec rule
// max(2 s, min(4 × RTO, 3 s)) (R17: the 2 s floor keeps a slow server-side
// read, e.g. a cold disk or CHD decompress, from looking like a dead link).
func (c *Client) stallTimeout() time.Duration {
	if c.opts.StallTimeout > 0 {
		return c.opts.StallTimeout
	}
	rto := c.sess.Stats().RTO
	if rto <= 0 {
		rto = time.Second
	}
	return max(2*time.Second, min(4*rto, 3*time.Second))
}

// supervise resumes the session when outstanding requests stall: no
// packet from the server for stallTimeout.
func (c *Client) supervise() {
	defer c.wg.Done()
	t := time.NewTicker(25 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
		}
		c.mu.Lock()
		n := len(c.calls)
		c.mu.Unlock()
		idle := time.Since(time.Unix(0, c.lastRx.Load()))
		if n > 0 && idle > c.stallTimeout() {
			c.Resume()
		}
	}
}

// startSend queues one send attempt of cl. Called with c.mu held, so
// re-issues after Reset are queued in request order.
func (c *Client) startSend(cl *call) {
	cl.sends++
	reissue := cl.sends > 1
	ch := c.sess.SendMessageAsync(cl.id, cl.hdr, cl.data)
	go func() {
		select {
		case err := <-ch:
			// ErrReset/ErrDeadPeer: the next Resume re-issues it.
			if err == nil && reissue {
				c.stats.reissued.Add(1)
			}
		case <-c.ctx.Done():
		}
	}()
}

// do posts the reply buffers, sends the request and returns the reply.
// Mutating requests (everything but offset READ, BREAD and GETSTAT) are
// serialized: at most one is outstanding (R13).
func (c *Client) do(hdr, data []byte, replyCap int) (rhdr, rdata []byte, err error) {
	if isMutating(hdr) && !c.opts.UnsafePipelineMutating {
		c.mutMu.Lock()
		defer c.mutMu.Unlock()
	}
	ch, cl, err := c.start(hdr, data, replyCap)
	if err != nil {
		return nil, nil, err
	}
	return c.wait(ch, cl)
}

func (c *Client) start(hdr, data []byte, replyCap int) (<-chan udprdma2.RecvResult, *call, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx.Err() != nil {
		return nil, nil, ErrClosed
	}
	id := c.nextID
	for c.calls[id] != nil || id == 0 {
		id = (id + 1) & udprdma2.MaxRequestID
	}
	c.nextID = (id + 1) & udprdma2.MaxRequestID
	cl := &call{id: id, hdr: hdr, data: data, replyBuf: make([]byte, replyCap), replyHdr: make([]byte, 60)}
	c.calls[id] = cl
	if len(c.calls) == 1 {
		c.lastRx.Store(time.Now().UnixNano()) // stall clock starts now
	}
	ch := c.sess.PostRecv(id, cl.replyBuf, cl.replyHdr) // post before send
	c.startSend(cl)
	return ch, cl, nil
}

func (c *Client) wait(ch <-chan udprdma2.RecvResult, cl *call) ([]byte, []byte, error) {
	defer func() {
		c.mu.Lock()
		delete(c.calls, cl.id)
		c.mu.Unlock()
	}()
	select {
	case r := <-ch:
		if r.Err != nil {
			c.mu.Lock()
			lost := cl.lost
			c.mu.Unlock()
			if lost {
				return nil, nil, ErrSessionLost
			}
			return nil, nil, r.Err
		}
		return cl.replyHdr[:r.HdrN], cl.replyBuf[:r.N], nil
	case <-c.ctx.Done():
		return nil, nil, ErrClosed
	}
}

// Close ends the client (the server keeps the session until its idle TTL).
func (c *Client) Close() error {
	c.cancel()
	if s := c.sessP.Load(); s != nil {
		s.Close()
	}
	if conn := c.conn.Load(); conn != nil {
		conn.Close()
	}
	c.wg.Wait()
	return nil
}

var le = binary.LittleEndian

func isMutating(hdr []byte) bool {
	if len(hdr) == 0 {
		return true
	}
	switch udpfs.MsgType(hdr[0]) {
	case udpfs.MsgReadReq:
		return len(hdr) < 20
	case udpfs.MsgBreadReq, udpfs.MsgGetstatReq:
		return false
	}
	return true
}

// checkHandle fails fast for a handle of a lost session.
func (c *Client) checkHandle(h Handle) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.gone[h]; ok {
		return ErrSessionLost
	}
	return nil
}

// Raw sends one request (app header + data) and returns the raw reply.
// For tools and tests; it follows the same R13 serialization as the typed
// calls.
func (c *Client) Raw(hdr, data []byte, replyCap int) (rhdr, rdata []byte, err error) {
	return c.do(hdr, data, replyCap)
}

func result(rhdr []byte, want udpfs.MsgType, at int) (int32, error) {
	if len(rhdr) < at+4 || udpfs.MsgType(rhdr[0]) != want {
		return 0, fmt.Errorf("udpfs2client: bad reply %x", rhdr)
	}
	return int32(le.Uint32(rhdr[at:])), nil
}

func pathData(path string) []byte {
	b := append([]byte(path), 0)
	for len(b)%4 != 0 {
		b = append(b, 0)
	}
	return b
}

// Open opens path with UDPFS flags (udpfs.Flag_ReadOnly, ...).
func (c *Client) Open(path string, flags int) (Handle, error) {
	hdr := make([]byte, 8)
	hdr[0] = byte(udpfs.MsgOpenReq)
	le.PutUint16(hdr[2:], uint16(flags))
	rh, _, err := c.do(hdr, pathData(path), 64)
	if err != nil {
		return 0, err
	}
	r, err := result(rh, udpfs.MsgOpenReply, 4)
	if err != nil {
		return 0, err
	}
	if r < 0 {
		return 0, udpfs.Errno(r)
	}
	c.mu.Lock()
	c.handles[Handle(r)] = struct{}{}
	delete(c.gone, Handle(r))
	c.mu.Unlock()
	return Handle(r), nil
}

// CloseFile closes a handle.
func (c *Client) CloseFile(h Handle) error {
	if err := c.checkHandle(h); err != nil {
		return err
	}
	c.mu.Lock()
	delete(c.handles, h)
	c.mu.Unlock()
	hdr := make([]byte, 8)
	hdr[0] = byte(udpfs.MsgCloseReq)
	le.PutUint32(hdr[4:], uint32(h))
	rh, _, err := c.do(hdr, nil, 0)
	if err != nil {
		return err
	}
	r, err := result(rh, udpfs.MsgCloseReply, 4)
	if err == nil && r < 0 {
		err = udpfs.Errno(r)
	}
	return err
}

func readHdr(h Handle, off int64, n int) []byte {
	hdr := make([]byte, 20)
	hdr[0] = byte(udpfs.MsgReadReq)
	le.PutUint32(hdr[4:], uint32(h))
	le.PutUint32(hdr[8:], uint32(n))
	le.PutUint64(hdr[12:], uint64(off))
	return hdr
}

// ReadAsync starts a read of up to n bytes at off; many may be outstanding
// (pipelining). The result is short at end of file.
func (c *Client) ReadAsync(h Handle, off int64, n int) <-chan ReadResult {
	out := make(chan ReadResult, 1)
	if err := c.checkHandle(h); err != nil {
		out <- ReadResult{Err: err}
		return out
	}
	ch, cl, err := c.start(readHdr(h, off, n), nil, n)
	if err != nil {
		out <- ReadResult{Err: err}
		return out
	}
	go func() {
		rh, data, err := c.wait(ch, cl)
		if err == nil {
			var r int32
			if r, err = result(rh, udpfs.MsgResultReply, 4); err == nil && r < 0 {
				err = udpfs.Errno(r)
			}
		}
		if err != nil {
			out <- ReadResult{Err: err}
			return
		}
		out <- ReadResult{Data: data}
	}()
	return out
}

// Read reads up to n bytes at off.
func (c *Client) Read(h Handle, off int64, n int) ([]byte, error) {
	r := <-c.ReadAsync(h, off, n)
	return r.Data, r.Err
}

// Write writes b at off. It returns once the server has applied and
// fsynced it; across resumes it is re-issued with the same request_id and
// applied exactly once.
// The data is kept until the reply arrives so a re-issue is byte-identical;
// writes of at most 64 KiB are recommended (wire spec).
func (c *Client) Write(h Handle, off int64, b []byte) error {
	if err := c.checkHandle(h); err != nil {
		return err
	}
	hdr := make([]byte, 20)
	hdr[0] = byte(udpfs.MsgWriteReq)
	le.PutUint32(hdr[4:], uint32(h))
	le.PutUint32(hdr[8:], uint32(len(b)))
	le.PutUint64(hdr[12:], uint64(off))
	rh, _, err := c.do(hdr, append([]byte(nil), b...), 0)
	if err != nil {
		return err
	}
	r, err := result(rh, udpfs.MsgWriteDone, 4)
	if err != nil {
		return err
	}
	if r < 0 {
		return udpfs.Errno(r)
	}
	if int(r) != len(b) {
		return fmt.Errorf("udpfs2client: short write %d of %d", r, len(b))
	}
	return nil
}
