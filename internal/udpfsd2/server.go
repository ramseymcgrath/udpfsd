// Package udpfsd2 is the UDPFS server over the UDPRDMA v2 transport:
// sessions keyed by session_id that survive address changes and outages,
// pipelined request handling and exactly-once writes.
package udpfsd2

import (
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pcm720/udpfsd/internal/metrics"
	"github.com/pcm720/udpfsd/udpfs"
	"github.com/pcm720/udpfsd/udprdma2"
)

// Config configures a Server. Zero values take the defaults noted.
type Config struct {
	DiscoveryAddr string // HELLO listen address; default ":62976"
	DataAddr      string // DATA/ACK (and HELLO) address; default ":62977"
	FS            udpfs.PositionalFS
	// MaxPayload caps the negotiated payload: a HELLO probing P is answered
	// only if P <= MaxPayload. Default 1408.
	MaxPayload int
	// DeadPeer is the per-session dead-peer deadline for replies; default
	// 60 s. After it fires, the session (and its handles) stays until
	// IdleTTL and a HELLO with the same session_id resumes it.
	DeadPeer time.Duration
	// IdleTTL drops a session, closing the handles it owns, after this long
	// without a packet from its client; default 1 h.
	IdleTTL time.Duration
	// QueuedReplies bounds replies handed to the transport per session (one
	// streaming, the rest queued behind it so the next starts at once);
	// default 8 (R19: a slot is held until its reply is fully ACKed, so at
	// WAN RTTs this caps pipelined reads at QueuedReplies x size per RTT).
	QueuedReplies int
	// MaxBurst caps DATA packets sent back to back to one client (see
	// udprdma2.Config.MaxBurst); default 8, negative disables the cap.
	MaxBurst int
	// MaxSessions caps live sessions; a HELLO for a new session beyond it
	// evicts the session idle longest. Default 32.
	MaxSessions int
	Verbose     bool
	// Metrics receives per-session metrics; nil means metrics.Nop().
	Metrics metrics.Sink
	// MetricsEvery is the per-session gauge interval; default 1 s.
	MetricsEvery time.Duration
	// StallAfter is how long outstanding requests may go without progress
	// before udpfsd.stall counts an episode; default 1 s.
	StallAfter time.Duration
	// Keys, when not nil, makes the server answer only HELLOs signed with
	// the key of the device they name (udprdma2.SignHello); all others are
	// ignored without an answer. nil accepts every HELLO (a trusted LAN).
	Keys udprdma2.KeySet
	// MaxDevices, with a shared ("*") key in Keys: the shared key works for
	// the first MaxDevices devices that sign in with it and is refused from
	// any other afterwards. Devices with a key line of their own do not
	// count. 0 = no limit.
	MaxDevices int
	// DevicesFile keeps those devices across restarts; "" = memory only.
	DevicesFile string
	// AuthFailLimit, with Keys: after this many refused HELLOs from one IP
	// address within a minute, every HELLO from it is ignored for
	// AuthLockout, unless that address has a live session (so a forged
	// source address cannot cut off a console that is playing). Default 10;
	// negative disables.
	AuthFailLimit int
	// AuthLockout is how long such an address stays ignored; default 10 min.
	AuthLockout time.Duration
	// NSTATAddr, when set, binds a UDP listener forwarding the PS2's NSTAT
	// lines (from IPs with a live session) as ps2.client.<key> gauges.
	NSTATAddr string
}

// FIFO bounds per session: past either, the dispatcher stops pulling from
// the transport, whose Incoming queue then fills and drops new requests
// un-ACKed (the client retransmits) instead of the server buffering them.
const (
	maxQueuedRequests = 64
	maxQueuedBytes    = 8 << 20
)

// Stats are server-wide counters.
type Stats struct {
	Sessions      int    // live sessions
	Resets        uint64 // HELLOs that reset a session to a new epoch
	Rebinds       uint64 // HELLOs that moved a session to a new address
	Resumes       uint64 // HELLOs for an existing session (resumed=1)
	DeadPeers     uint64 // replies abandoned to the dead-peer deadline
	WriteDups     uint64 // re-issued mutating requests answered without re-executing
	WritesApplied uint64 // writes applied to the file system
	// ReissuesDropped counts re-issues not queued because the server still
	// held the original request (its reply goes out once).
	ReissuesDropped uint64
	// MutatingOverlap counts mutating requests that arrived while another
	// from the same session was queued or executing: the client broke R13
	// (they still run, in arrival order).
	MutatingOverlap uint64
	Evicted         uint64 // sessions evicted by MaxSessions
	AuthRejected    uint64 // HELLOs ignored: unsigned, unknown device or bad tag
	AuthLockouts    uint64 // addresses locked out after AuthFailLimit refusals
	AuthLockedDrops uint64 // HELLOs ignored unread from a locked-out address
}

type counters struct {
	resets, rebinds, resumes, deadPeers, writeDups, writesApplied atomic.Uint64
	reissuesDropped, mutatingOverlap, evicted                     atomic.Uint64
	authRejected, authLockouts, authLockedDrops                   atomic.Uint64
	authLogged                                                    atomic.Int64 // UnixNano of the last rejection logged
}

// Server is a v2 UDPFS server.
type Server struct {
	cfg        Config
	disc, data *net.UDPConn

	mu     sync.Mutex
	peers  map[uint32]*peer // by session_id
	byAddr map[string]*peer // by current client address

	devices   *deviceList // nil without MaxDevices
	authMu    sync.Mutex
	authFails map[string]*authFail // by client IP address

	handles handleTable
	nstat   *metrics.NSTATListener
	stats   counters
	done    chan struct{}
	wg      sync.WaitGroup
	once    sync.Once
}

// New binds the sockets and starts serving.
func New(cfg Config) (*Server, error) {
	if cfg.FS == nil {
		return nil, errors.New("udpfsd2: Config.FS is required")
	}
	if cfg.DiscoveryAddr == "" {
		cfg.DiscoveryAddr = ":62976"
	}
	if cfg.DataAddr == "" {
		cfg.DataAddr = ":62977"
	}
	if cfg.MaxPayload <= 0 {
		cfg.MaxPayload = 1408
	}
	if cfg.DeadPeer <= 0 {
		cfg.DeadPeer = 60 * time.Second
	}
	if cfg.IdleTTL <= 0 {
		cfg.IdleTTL = time.Hour
	}
	if cfg.MaxBurst == 0 {
		cfg.MaxBurst = 8
	} else if cfg.MaxBurst < 0 {
		cfg.MaxBurst = 0
	}
	if cfg.QueuedReplies <= 0 {
		cfg.QueuedReplies = 8
	}
	if cfg.MaxSessions <= 0 {
		cfg.MaxSessions = 32
	}
	if cfg.AuthFailLimit == 0 {
		cfg.AuthFailLimit = 10
	}
	if cfg.AuthLockout <= 0 {
		cfg.AuthLockout = 10 * time.Minute
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.Nop()
	}
	if cfg.MetricsEvery <= 0 {
		cfg.MetricsEvery = time.Second
	}
	if cfg.StallAfter <= 0 {
		cfg.StallAfter = time.Second
	}
	s := &Server{
		cfg:       cfg,
		peers:     map[uint32]*peer{},
		byAddr:    map[string]*peer{},
		authFails: map[string]*authFail{},
		handles:   handleTable{m: map[int32]*handleEntry{}},
		done:      make(chan struct{}),
	}
	var err error
	if cfg.MaxDevices > 0 && cfg.Keys != nil {
		if s.devices, err = loadDeviceList(cfg.DevicesFile, cfg.MaxDevices); err != nil {
			return nil, fmt.Errorf("udpfsd2: device list: %w", err)
		}
		if n := len(s.devices.ids); n > 0 {
			log.Printf("udpfsd2: shared key: %d of %d device(s) known", n, cfg.MaxDevices)
		}
	}
	if s.disc, err = listen(cfg.DiscoveryAddr); err != nil {
		return nil, err
	}
	if s.data, err = listen(cfg.DataAddr); err != nil {
		s.disc.Close()
		return nil, err
	}
	if cfg.NSTATAddr != "" {
		if s.nstat, err = metrics.ListenNSTAT(cfg.NSTATAddr, s.sessionForIP, cfg.Metrics); err != nil {
			s.disc.Close()
			s.data.Close()
			return nil, err
		}
	}
	s.wg.Add(3)
	go s.readLoop(s.disc)
	go s.readLoop(s.data)
	go s.janitor()
	log.Printf("udpfsd2: v2 server on %s (discovery) / %s (data), dead peer %v, idle TTL %v",
		s.disc.LocalAddr(), s.data.LocalAddr(), cfg.DeadPeer, cfg.IdleTTL)
	return s, nil
}

func listen(addr string) (*net.UDPConn, error) {
	a, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		return nil, err
	}
	c, err := net.ListenUDP("udp4", a)
	if err != nil {
		return nil, err
	}
	c.SetReadBuffer(4 << 20)
	c.SetWriteBuffer(4 << 20)
	return c, nil
}

func (s *Server) DiscoveryAddr() *net.UDPAddr { return s.disc.LocalAddr().(*net.UDPAddr) }
func (s *Server) DataAddr() *net.UDPAddr      { return s.data.LocalAddr().(*net.UDPAddr) }

// Stats returns a snapshot of the server counters.
func (s *Server) Stats() Stats {
	s.mu.Lock()
	n := len(s.peers)
	s.mu.Unlock()
	return Stats{
		Sessions:        n,
		Resets:          s.stats.resets.Load(),
		Rebinds:         s.stats.rebinds.Load(),
		AuthRejected:    s.stats.authRejected.Load(),
		AuthLockouts:    s.stats.authLockouts.Load(),
		AuthLockedDrops: s.stats.authLockedDrops.Load(),
		Resumes:         s.stats.resumes.Load(),
		DeadPeers:       s.stats.deadPeers.Load(),
		WriteDups:       s.stats.writeDups.Load(),
		WritesApplied:   s.stats.writesApplied.Load(),

		ReissuesDropped: s.stats.reissuesDropped.Load(),
		MutatingOverlap: s.stats.mutatingOverlap.Load(),
		Evicted:         s.stats.evicted.Load(),
	}
}

// Close stops the server and closes every session and handle.
func (s *Server) Close() {
	s.once.Do(func() {
		close(s.done)
		s.disc.Close()
		s.data.Close()
		if s.nstat != nil {
			s.nstat.Close()
		}
		s.mu.Lock()
		peers := make([]*peer, 0, len(s.peers))
		for _, p := range s.peers {
			peers = append(peers, p)
		}
		s.peers, s.byAddr = map[uint32]*peer{}, map[string]*peer{}
		s.mu.Unlock()
		for _, p := range peers {
			p.close()
			s.releasePeer(p)
		}
		s.wg.Wait()
	})
}

func (s *Server) readLoop(c *net.UDPConn) {
	defer s.wg.Done()
	buf := make([]byte, 65536)
	for {
		n, addr, err := c.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-s.done:
				return
			default:
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		s.onPacket(buf[:n], addr)
	}
}

func (s *Server) onPacket(b []byte, addr *net.UDPAddr) {
	if len(b) < 2 {
		return
	}
	switch b[0] & 0xF {
	case udprdma2.TypeHello:
		typ, _, v, err := udprdma2.Parse(b)
		if err != nil || typ != udprdma2.TypeHello {
			return
		}
		s.onHello(v.(udprdma2.Hello), b, addr)
	case udprdma2.TypeData, udprdma2.TypeAck:
		s.mu.Lock()
		p := s.byAddr[addr.String()]
		s.mu.Unlock()
		if p != nil {
			p.lastRx.Store(time.Now().UnixNano())
			p.sess.OnPacket(b) // copies what it keeps; never blocks
		}
	}
}

// onHello creates, resumes or rebinds a session (see the wire spec,
// "Transport rules" and "UDPFS over v2").
func (s *Server) onHello(h udprdma2.Hello, pkt []byte, addr *net.UDPAddr) {
	if h.ServiceID != udprdma2.ServiceID || h.Version != udprdma2.Version {
		return
	}
	pktLen := len(pkt)
	dev, signed := udprdma2.HelloDevice(pkt)
	if s.cfg.Keys != nil {
		if s.authLocked(addr) {
			s.stats.authLockedDrops.Add(1)
			return
		}
		// No answer of any kind: a stranger learns nothing, not even that
		// a server is here.
		why := ""
		if !signed {
			why = "not signed"
		} else if key := s.cfg.Keys.Lookup(dev); key == nil {
			why = "unknown device " + dev.String()
		} else if !udprdma2.VerifyHello(pkt, key) {
			why = "wrong key for device " + dev.String()
		} else if _, own := s.cfg.Keys[dev]; !own && s.devices != nil && !s.devices.admit(dev, addr) {
			why = fmt.Sprintf("new device %s, and the shared key's %d device(s) are taken", dev, s.cfg.MaxDevices)
		}
		if why != "" {
			s.rejectHello(addr, why)
			s.authFailed(addr)
			return
		}
	}
	// MTU probe: answer only if the payload fits our cap and the padding
	// really arrived (pktLen, not pad_len, is what crossed the path).
	p := int(h.MaxPayload)
	if p < 64 || p > s.cfg.MaxPayload || pktLen < udprdma2.DataHdrLen+p {
		return
	}
	a := *addr
	var evict, displaced *peer
	s.mu.Lock()
	pr, existed := s.peers[h.SessionID]
	resumed := false // a new session is fresh (R22)
	if existed && s.cfg.Keys != nil && pr.dev != dev {
		// A session stays with the device that opened it: another
		// device's key does not let it take the session over.
		s.mu.Unlock()
		s.rejectHello(addr, fmt.Sprintf("session %08x belongs to device %s, not %s", h.SessionID, pr.dev, dev))
		return
	}
	if existed && s.cfg.Keys != nil && pr.addr.Load().String() != a.String() && pr.sameEpoch(h.Epoch) {
		// A session only moves to a new address for a HELLO of a newer
		// epoch, which a client's resume always is. One of the current
		// epoch from elsewhere is a copy of a HELLO already seen (anyone
		// who recorded it could send it), not our client.
		s.mu.Unlock()
		s.rejectHello(addr, fmt.Sprintf("session %08x: HELLO of the current epoch from a new address", h.SessionID))
		return
	}
	if !existed {
		if len(s.peers) >= s.cfg.MaxSessions {
			evict = s.oldestLocked()
			s.dropLocked(evict)
		}
		pr = s.newPeer(h.SessionID, &a, h.Epoch, p)
		pr.dev = dev
		s.peers[h.SessionID] = pr
		displaced = s.takeAddrLocked(pr, &a)
		pr.lastRx.Store(time.Now().UnixNano())
		s.mu.Unlock()
		// Always logged (one line per connection): who connected and when.
		if s.cfg.Keys != nil {
			log.Printf("udpfsd2: new session %08x from %s, device %s (payload %d, epoch %d)", h.SessionID, &a, dev, p, h.Epoch)
		} else {
			log.Printf("udpfsd2: new session %08x from %s (payload %d, epoch %d)", h.SessionID, &a, p, h.Epoch)
		}
	} else {
		// Epochs only move forward (serial arithmetic, half window 128):
		// a delayed HELLO from an older epoch is ignored, not answered.
		var ok bool
		if ok, resumed = pr.hello(h.Epoch, p); !ok {
			s.mu.Unlock()
			return
		}
		old := pr.addr.Load()
		if old.String() != a.String() {
			if s.byAddr[old.String()] == pr {
				delete(s.byAddr, old.String())
			}
			pr.addr.Store(&a)
			pr.setTags(&a)
			pr.rebinds.Add(1)
			s.stats.rebinds.Add(1)
			log.Printf("udpfsd2: session %08x rebound %s -> %s", h.SessionID, old, &a)
		}
		displaced = s.takeAddrLocked(pr, &a)
		pr.lastRx.Store(time.Now().UnixNano())
		s.mu.Unlock()
		s.stats.resumes.Add(1)
	}
	if displaced != nil {
		// The address now belongs to another session: stop the old one
		// from sending there (M4). It keeps its handles (R27) and resumes
		// with its next HELLO.
		log.Printf("udpfsd2: session %08x displaced from %s by session %08x; quiescing it", displaced.id, &a, h.SessionID)
		displaced.quiesce()
	}
	if evict != nil {
		s.stats.evicted.Add(1)
		log.Printf("udpfsd2: %d sessions, evicting idle session %08x", s.cfg.MaxSessions, evict.id)
		evict.close()
		s.releasePeer(evict)
	}
	// HELLO_ACK is padded to 14 + P like the probe, so its arrival proves
	// the downlink carries P-byte payloads too.
	ack := udprdma2.MarshalHello(udprdma2.Hello{
		Ack:          true,
		ServiceID:    udprdma2.ServiceID,
		Version:      udprdma2.Version,
		SessionID:    h.SessionID,
		MaxPayload:   uint16(p),
		Flags:        boolFlag(resumed),
		ServerWindow: udprdma2.MaxWindow,
		Epoch:        h.Epoch,
		PadLen:       uint32(p - 8),
	})
	s.data.WriteToUDP(ack, &a)
}

// rejectHello counts an ignored HELLO and logs it, at most one line per 10 s
// (the port may face the internet).
func (s *Server) rejectHello(addr *net.UDPAddr, why string) {
	n := s.stats.authRejected.Add(1)
	now := time.Now().UnixNano()
	last := s.stats.authLogged.Load()
	if now-last < int64(10*time.Second) || !s.stats.authLogged.CompareAndSwap(last, now) {
		return
	}
	log.Printf("udpfsd2: ignored HELLO from %s: %s (%d ignored so far)", addr, why, n)
}

// authFail counts refused HELLOs from one IP address.
type authFail struct {
	n      int
	since  time.Time // start of the window n counts
	locked time.Time // HELLOs are ignored until then (zero: not locked)
}

const (
	authFailWindow = time.Minute
	authFailMax    = 4096 // addresses tracked; past it, new ones are not
)

// authLocked reports whether HELLOs from addr are being ignored: it is
// locked out and has no live session.
func (s *Server) authLocked(addr *net.UDPAddr) bool {
	if s.cfg.AuthFailLimit < 0 {
		return false
	}
	s.authMu.Lock()
	f := s.authFails[addr.IP.String()]
	locked := f != nil && time.Now().Before(f.locked)
	s.authMu.Unlock()
	if !locked {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.peers {
		if a := p.addr.Load(); a != nil && a.IP.Equal(addr.IP) {
			return false
		}
	}
	return true
}

// authFailed counts a refused HELLO from addr and locks the address out
// when it reaches the limit.
func (s *Server) authFailed(addr *net.UDPAddr) {
	if s.cfg.AuthFailLimit < 0 {
		return
	}
	ip, now := addr.IP.String(), time.Now()
	s.authMu.Lock()
	defer s.authMu.Unlock()
	f := s.authFails[ip]
	if f == nil {
		if len(s.authFails) >= authFailMax {
			for k, v := range s.authFails { // forget the ones that ran out
				if now.Sub(v.since) > authFailWindow && now.After(v.locked) {
					delete(s.authFails, k)
				}
			}
			if len(s.authFails) >= authFailMax {
				return
			}
		}
		f = &authFail{since: now}
		s.authFails[ip] = f
	}
	if now.Sub(f.since) > authFailWindow {
		f.n, f.since = 0, now
	}
	f.n++
	if f.n >= s.cfg.AuthFailLimit && !now.Before(f.locked) {
		f.locked = now.Add(s.cfg.AuthLockout)
		f.n = 0
		s.stats.authLockouts.Add(1)
		log.Printf("udpfsd2: %d refused HELLOs from %s within %v: ignoring it for %v", s.cfg.AuthFailLimit, ip, authFailWindow, s.cfg.AuthLockout)
	}
}

// takeAddrLocked maps a to pr and returns the session that held a before
// (nil if none or pr itself). s.mu held.
func (s *Server) takeAddrLocked(pr *peer, a *net.UDPAddr) *peer {
	k := a.String()
	old := s.byAddr[k]
	s.byAddr[k] = pr
	if old == pr {
		return nil
	}
	return old
}

// oldestLocked returns the session idle longest. s.mu held.
func (s *Server) oldestLocked() *peer {
	var o *peer
	for _, p := range s.peers {
		if o == nil || p.lastRx.Load() < o.lastRx.Load() {
			o = p
		}
	}
	return o
}

// dropLocked removes p from the maps. s.mu held; the caller closes it.
func (s *Server) dropLocked(p *peer) {
	if s.peers[p.id] == p {
		delete(s.peers, p.id)
	}
	if a := p.addr.Load(); s.byAddr[a.String()] == p {
		delete(s.byAddr, a.String())
	}
}

func boolFlag(b bool) uint16 {
	if b {
		return 1
	}
	return 0
}

// janitor drops sessions idle for longer than IdleTTL.
func (s *Server) janitor() {
	defer s.wg.Done()
	every := s.cfg.IdleTTL / 4
	every = max(min(every, 30*time.Second), 10*time.Millisecond)
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-t.C:
		}
		cutoff := time.Now().Add(-s.cfg.IdleTTL).UnixNano()
		var idle []*peer
		s.mu.Lock()
		for _, p := range s.peers {
			if p.lastRx.Load() < cutoff {
				idle = append(idle, p)
			}
		}
		for _, p := range idle {
			s.dropLocked(p)
		}
		s.mu.Unlock()
		for _, p := range idle {
			log.Printf("udpfsd2: session %08x idle for %v, closing it and its handles", p.id, s.cfg.IdleTTL)
			p.close()
			s.releasePeer(p)
		}
	}
}
