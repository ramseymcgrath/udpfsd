// Package udpfs2client is a reference UDPFS client over UDPRDMA v2. It is
// how the v2 server is tested before the PS2 client exists, and it follows
// the client rules of the wire spec: a random first epoch and previous+1
// on every HELLO, the reply buffer posted before the request is sent,
// 24-bit request_ids unique among in-flight requests, and after a resume
// (stall, Rebind) every outstanding request is re-issued with its original
// request_id, in request order.
package udpfs2client

import (
	"context"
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
	// re-issues them. Default 3 s.
	StallTimeout time.Duration
	// HelloInterval between HELLO retransmissions; default 300 ms.
	HelloInterval time.Duration
	// DialTimeout bounds Dial; default 10 s.
	DialTimeout time.Duration
	// DeadPeer for the client's transport; default 60 s. Requests are
	// re-issued after a resume either way.
	DeadPeer time.Duration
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
}

// ErrClosed is returned for requests on a closed Client.
var ErrClosed = errors.New("udpfs2client: closed")

var probeSizes = []int{1408, 1280, 1152}

type call struct {
	id       uint32
	hdr      []byte
	data     []byte
	replyBuf []byte
	replyHdr []byte
	res      <-chan udprdma2.RecvResult
	sends    int // send attempts started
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
	helloAck  chan udprdma2.Hello
	resumed   bool
	nextID    uint32
	calls     map[uint32]*call

	stats  struct{ resumes, reissued atomic.Uint64 }
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Dial opens a session with the server whose discovery socket is at
// serverAddr. sessionID identifies the session across rebinds.
func Dial(serverAddr string, sessionID uint32, opts Options) (*Client, error) {
	if opts.LocalAddr == "" {
		opts.LocalAddr = "0.0.0.0:0"
	}
	if opts.StallTimeout <= 0 {
		opts.StallTimeout = 3 * time.Second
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
	da, err := net.ResolveUDPAddr("udp4", serverAddr)
	if err != nil {
		return nil, err
	}
	c := &Client{
		opts:      opts,
		sessionID: sessionID,
		discAddr:  da,
		epoch:     uint8(rand.Intn(256)),
		helloAck:  make(chan udprdma2.Hello, 8),
		nextID:    1,
		calls:     map[uint32]*call{},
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
	payload, ack, err := c.handshake(sizes, opts.DialTimeout)
	if err != nil {
		c.Close()
		return nil, err
	}
	c.payload = payload
	c.resumed = ack.Flags&1 != 0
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
			case c.helloAck <- h:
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
	return udprdma2.MarshalHello(udprdma2.Hello{
		ServiceID:  udprdma2.ServiceID,
		Version:    udprdma2.Version,
		SessionID:  c.sessionID,
		MaxPayload: uint16(payload),
		Epoch:      epoch,
		PadLen:     uint32(payload - 8), // UDP payload = 14 + P
	})
}

// handshake sends HELLOs (one per candidate payload, largest first) until a
// HELLO_ACK for the current epoch arrives, then returns the largest payload
// acknowledged within one HelloInterval of the first answer.
func (c *Client) handshake(sizes []int, timeout time.Duration) (int, udprdma2.Hello, error) {
	c.helloMu.Lock()
	defer c.helloMu.Unlock()
	c.mu.Lock()
	epoch := c.epoch
	c.mu.Unlock()
	for drained := false; !drained; {
		select {
		case <-c.helloAck:
		default:
			drained = true
		}
	}
	var deadline <-chan time.Time
	if timeout > 0 {
		deadline = time.After(timeout)
	}
	tick := time.NewTicker(c.opts.HelloInterval)
	defer tick.Stop()
	send := func() {
		for _, p := range sizes {
			b := c.hello(p, epoch)
			c.mu.Lock()
			c.lastHello = b
			c.mu.Unlock()
			dst := c.discAddr
			if a := c.dataAddr.Load(); a != nil {
				// Resume: unicast to the data socket; the discovery
				// socket also answers in case the server restarted on a
				// different data port.
				c.conn.Load().WriteToUDP(b, a)
			}
			c.conn.Load().WriteToUDP(b, dst)
		}
	}
	send()
	var best *udprdma2.Hello
	var settle <-chan time.Time
	for {
		select {
		case h := <-c.helloAck:
			if h.Epoch != epoch {
				continue
			}
			if best == nil || h.MaxPayload > best.MaxPayload {
				hh := h
				best = &hh
			}
			if int(best.MaxPayload) == sizes[0] {
				return int(best.MaxPayload), *best, nil
			}
			if settle == nil {
				settle = time.After(c.opts.HelloInterval)
			}
		case <-settle:
			return int(best.MaxPayload), *best, nil
		case <-tick.C:
			if best == nil {
				send()
			}
		case <-deadline:
			return 0, udprdma2.Hello{}, fmt.Errorf("udpfs2client: no HELLO_ACK from %s", c.discAddr)
		case <-c.ctx.Done():
			return 0, udprdma2.Hello{}, ErrClosed
		}
	}
}

// Resume performs a HELLO exchange with a new epoch (retrying until the
// server answers or the client is closed), resets the transport and
// re-issues every outstanding request with its original request_id.
func (c *Client) Resume() error {
	c.resumeMu.Lock()
	defer c.resumeMu.Unlock()
	c.mu.Lock()
	c.epoch++
	payload := c.payload
	c.mu.Unlock()
	_, ack, err := c.handshake([]int{payload}, 0)
	if err != nil {
		return err
	}
	c.stats.resumes.Add(1)
	c.mu.Lock()
	c.resumed = ack.Flags&1 != 0
	c.sess.SetMaxPayload(int(ack.MaxPayload))
	c.sess.Reset(c.epoch)
	ids := make([]uint32, 0, len(c.calls))
	for id := range c.calls {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return idBefore(ids[i], ids[j]) })
	for _, id := range ids {
		c.startSend(c.calls[id]) // posts survive Reset; only re-send
	}
	c.lastRx.Store(time.Now().UnixNano())
	c.mu.Unlock()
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
	return Stats{Resumes: c.stats.resumes.Load(), Reissued: c.stats.reissued.Load()}
}

// supervise resumes the session when outstanding requests stall.
func (c *Client) supervise() {
	defer c.wg.Done()
	t := time.NewTicker(min(c.opts.StallTimeout/4, 250*time.Millisecond))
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
		if n > 0 && idle > c.opts.StallTimeout {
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
func (c *Client) do(hdr, data []byte, replyCap int) (rhdr, rdata []byte, err error) {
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
	return Handle(r), nil
}

// CloseFile closes a handle.
func (c *Client) CloseFile(h Handle) error {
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
func (c *Client) Write(h Handle, off int64, b []byte) error {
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
