package metrics

import (
	"errors"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxNSTATLine = 512
	maxNSTATKeys = 32
)

func sanitizeKey(k string) string {
	b := []byte(strings.ToLower(k))
	for i, c := range b {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
			b[i] = '_'
		}
	}
	return string(b)
}

// ParseNSTAT parses "NSTAT k=v k=v ...". The marker may follow a prefix
// (udptty may add one); a trailing CR/LF is ignored. Keys are lowercased
// and sanitized to [a-z0-9_], malformed pairs are skipped, at most 32 keys
// are kept and lines over 512 bytes are rejected. ok is false when the
// line is not an NSTAT line or carries no valid pair.
func ParseNSTAT(line string) (map[string]float64, bool) {
	if len(line) > maxNSTATLine {
		return nil, false
	}
	i := strings.Index(line, "NSTAT ")
	if i < 0 {
		return nil, false
	}
	out := map[string]float64{}
	for _, f := range strings.Fields(strings.Trim(line[i+6:], "\r\n\x00")) {
		k, v, found := strings.Cut(f, "=")
		if !found {
			continue
		}
		k = sanitizeKey(k)
		x, err := strconv.ParseFloat(v, 64)
		if k == "" || err != nil || math.IsNaN(x) || math.IsInf(x, 0) {
			continue
		}
		if _, dup := out[k]; !dup && len(out) >= maxNSTATKeys {
			break
		}
		out[k] = x
	}
	return out, len(out) > 0
}

// Framing (ruling R15): a record is one "NSTAT " line terminated by '\n'
// (CRLF accepted). The IOP emits each full line in a single sendto ending in
// '\n'. A datagram may carry several terminated lines; a final line without
// a terminator is truncated or split, so it is discarded. A prefix before
// "NSTAT " (e.g. a udptty tag) is tolerated. Per session, at most
// maxSessionKeys distinct keys are forwarded (extra keys dropped) and at
// most one datagram per minNSTATGap is accepted (the rest dropped); every
// drop is counted (NSTATStats, and udpfsd.nstat_dropped with a reason tag).
const (
	maxSessionKeys = 64
	minNSTATGap    = 100 * time.Millisecond
	maxSessions    = 1024 // limiter-state entries kept; the stalest is evicted past it

	maxGaugesPerDatagram = 64 // bounds sink writes per datagram; excess counted
)

// NSTATStats counts datagrams and keys the listener dropped.
type NSTATStats struct {
	RateLimited   uint64 // datagrams dropped by the per-session rate limit
	KeysDropped   uint64 // keys dropped by the per-session distinct-key cap
	Unterminated  uint64 // trailing NSTAT lines discarded for lacking '\n'
	GaugesDropped uint64 // gauges beyond the per-datagram cap
}

type sessState struct {
	last time.Time
	keys map[string]struct{}
}

// NSTATListener receives NSTAT datagrams and forwards each key as the gauge
// ps2.client.<key>, tagged session:<hex>.
type NSTATListener struct {
	conn *net.UDPConn
	wg   sync.WaitGroup
	sink Sink

	mu       sync.Mutex
	sessions map[string]*sessState
	stats    NSTATStats
}

// Stats returns the drop counters.
func (l *NSTATListener) Stats() NSTATStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stats
}

func (l *NSTATListener) drop(reason string, n uint64) {
	l.mu.Lock()
	switch reason {
	case "rate":
		l.stats.RateLimited += n
	case "gauges":
		l.stats.GaugesDropped += n
	case "keys":
		l.stats.KeysDropped += n
	default:
		l.stats.Unterminated += n
	}
	l.mu.Unlock()
	l.sink.Count("udpfsd.nstat_dropped", int64(n), "reason:"+reason)
}

// admit applies the per-session rate limit to one datagram.
func (l *NSTATListener) admit(sess string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.sessions[sess]
	if st == nil {
		if len(l.sessions) >= maxSessions { // evict the stalest, not everyone
			var old string
			var oldT time.Time
			for k, v := range l.sessions {
				if old == "" || v.last.Before(oldT) {
					old, oldT = k, v.last
				}
			}
			delete(l.sessions, old)
		}
		st = &sessState{keys: map[string]struct{}{}}
		l.sessions[sess] = st
	}
	now := time.Now()
	if !st.last.IsZero() && now.Sub(st.last) < minNSTATGap {
		return false
	}
	st.last = now
	return true
}

// allowKey reports whether sess may forward key (distinct-key cap).
func (l *NSTATListener) allowKey(sess, key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.sessions[sess]
	if st == nil {
		return false
	}
	if _, ok := st.keys[key]; ok {
		return true
	}
	if len(st.keys) >= maxSessionKeys {
		return false
	}
	st.keys[key] = struct{}{}
	return true
}

// ListenNSTAT binds addr. lookup maps a source IP (the port is ignored) to
// the hex session id of a live session; datagrams from other IPs are dropped.
func ListenNSTAT(addr string, lookup func(ip net.IP) (session string, ok bool), sink Sink) (*NSTATListener, error) {
	a, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		return nil, err
	}
	c, err := net.ListenUDP("udp4", a)
	if err != nil {
		return nil, err
	}
	l := &NSTATListener{conn: c, sink: sink, sessions: map[string]*sessState{}}
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		buf := make([]byte, 4096)
		for {
			n, src, err := c.ReadFromUDP(buf)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return
				}
				continue
			}
			sess, ok := lookup(src.IP)
			if !ok {
				continue
			}
			// Parse before touching the limiter or the drop counters:
			// udptty also broadcasts the IOP's other printf output here.
			data := string(buf[:n])
			tail := ""
			if k := strings.LastIndexByte(data, '\n'); k < 0 {
				data, tail = "", data
			} else {
				data, tail = data[:k+1], data[k+1:]
			}
			var recs []map[string]float64
			for _, line := range strings.Split(data, "\n") {
				if m, ok := ParseNSTAT(strings.TrimSuffix(line, "\r")); ok {
					recs = append(recs, m)
				}
			}
			if strings.Contains(tail, "NSTAT ") {
				l.drop("unterminated", 1) // truncated or split line (R15)
			}
			if len(recs) == 0 {
				continue
			}
			if !l.admit(sess) {
				l.drop("rate", 1)
				continue
			}
			var droppedKeys, droppedGauges uint64
			sent := 0
			for _, m := range recs {
				for k, v := range m {
					switch {
					case !l.allowKey(sess, k):
						droppedKeys++
					case sent >= maxGaugesPerDatagram:
						droppedGauges++
					default:
						sent++
						sink.Gauge("ps2.client."+k, v, "session:"+sess)
					}
				}
			}
			if droppedKeys > 0 {
				l.drop("keys", droppedKeys)
			}
			if droppedGauges > 0 {
				l.drop("gauges", droppedGauges)
			}
		}
	}()
	return l, nil
}

// Addr is the bound address.
func (l *NSTATListener) Addr() net.Addr { return l.conn.LocalAddr() }

// Close stops the listener.
func (l *NSTATListener) Close() { l.conn.Close(); l.wg.Wait() }
