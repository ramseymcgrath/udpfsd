package metrics

import (
	"context"
	"errors"
	"log"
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

	// IOP chatter (every non-NSTAT line: udprdma stall/reconn events and
	// udptty printf output) from live-session IPs goes to the server log as
	// "ps2: <ip> <line>", at most logLinesPerSec per IP (burst as much),
	// each line cut to maxLogLine bytes. Dropped lines are counted
	// (NSTATStats.LogDropped, udpfsd.ps2_log_dropped) and the count is
	// noted on the next line logged for that IP.
	logLinesPerSec = 20
	maxLogLine     = 200
)

// NSTATStats counts datagrams and keys the listener dropped.
type NSTATStats struct {
	RateLimited   uint64 // datagrams dropped by the per-session rate limit
	KeysDropped   uint64 // keys dropped by the per-session distinct-key cap
	Unterminated  uint64 // trailing NSTAT lines discarded for lacking '\n'
	GaugesDropped uint64 // gauges beyond the per-datagram cap
	LogDropped    uint64 // non-NSTAT lines not logged (per-IP line rate)
}

// logBucket is the per-IP token bucket for logged lines.
type logBucket struct {
	tokens  float64
	last    time.Time
	dropped uint64 // since the last logged line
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

	logf func(format string, args ...any)

	mu       sync.Mutex
	sessions map[string]*sessState
	logRate  map[string]*logBucket // by source IP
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

// admitLog applies the per-IP line rate to one non-NSTAT line. It returns
// whether to log it and how many lines were dropped since the last one
// logged.
func (l *NSTATListener) admitLog(ip string, now time.Time) (ok bool, skipped uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.logRate[ip]
	if b == nil {
		if len(l.logRate) >= maxSessions {
			var old string
			var oldT time.Time
			for k, v := range l.logRate {
				if old == "" || v.last.Before(oldT) {
					old, oldT = k, v.last
				}
			}
			delete(l.logRate, old)
		}
		b = &logBucket{tokens: logLinesPerSec, last: now}
		l.logRate[ip] = b
	}
	b.tokens = min(logLinesPerSec, b.tokens+now.Sub(b.last).Seconds()*logLinesPerSec)
	b.last = now
	if b.tokens < 1 {
		b.dropped++
		l.stats.LogDropped++
		return false, 0
	}
	b.tokens--
	skipped, b.dropped = b.dropped, 0
	return true, skipped
}

// logLine logs one IOP chatter line from ip (see logLinesPerSec).
func (l *NSTATListener) logLine(ip, line string) {
	line = strings.TrimRight(line, "\r\n\x00")
	if strings.TrimSpace(line) == "" {
		return
	}
	ok, skipped := l.admitLog(ip, time.Now())
	if !ok {
		l.sink.Count("udpfsd.ps2_log_dropped", 1)
		return
	}
	cut := ""
	if len(line) > maxLogLine {
		line, cut = line[:maxLogLine], "...(cut)"
	}
	// Control bytes from the PS2 never reach the log as-is.
	line = strings.Map(func(r rune) rune {
		if r < 0x20 && r != '\t' || r == 0x7f {
			return '.'
		}
		return r
	}, line)
	if skipped > 0 {
		l.logf("ps2: %s %s%s (%d lines dropped before this, rate limit)", ip, line, cut, skipped)
		return
	}
	l.logf("ps2: %s %s%s", ip, line, cut)
}

// ListenNSTAT binds addr. lookup maps a source IP (the port is ignored) to
// the hex session id of a live session; datagrams from other IPs are dropped.
// NSTAT lines become gauges; every other line (IOP events and udptty printf
// output) is logged as "ps2: <ip> <line>", rate limited per IP.
//
// The socket is bound with SO_REUSEADDR so a debug listener (e.g. a second
// "socat -u UDP-RECV:18194,reuseaddr -") can share the port: udptty
// broadcasts, and a broadcast datagram is delivered to every socket bound
// to the port. SO_REUSEPORT is deliberately not set: on Linux it load
// balances unicast datagrams across the sockets in the group, so a debug
// listener would steal NSTAT lines sent to the server unicast.
func ListenNSTAT(addr string, lookup func(ip net.IP) (session string, ok bool), sink Sink) (*NSTATListener, error) {
	return listenNSTAT(addr, lookup, sink, log.Printf)
}

func listenNSTAT(addr string, lookup func(ip net.IP) (session string, ok bool), sink Sink, logf func(string, ...any)) (*NSTATListener, error) {
	if _, err := net.ResolveUDPAddr("udp4", addr); err != nil {
		return nil, err
	}
	lc := net.ListenConfig{Control: reuseAddrControl}
	pc, err := lc.ListenPacket(context.Background(), "udp4", addr)
	if err != nil {
		return nil, err
	}
	c := pc.(*net.UDPConn)
	l := &NSTATListener{conn: c, sink: sink, logf: logf, sessions: map[string]*sessState{}, logRate: map[string]*logBucket{}}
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
			ip := src.IP.String()
			for _, line := range strings.Split(data, "\n") {
				if m, ok := ParseNSTAT(strings.TrimSuffix(line, "\r")); ok {
					recs = append(recs, m)
				} else if !strings.Contains(line, "NSTAT ") {
					l.logLine(ip, line)
				}
			}
			if strings.Contains(tail, "NSTAT ") {
				l.drop("unterminated", 1) // truncated or split line (R15)
			} else {
				l.logLine(ip, tail) // a printf without '\n' is still worth seeing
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
