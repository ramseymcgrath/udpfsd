package metrics

import (
	"errors"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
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

// NSTATListener receives NSTAT datagrams and forwards each key as the gauge
// ps2.client.<key>, tagged session:<hex>.
type NSTATListener struct {
	conn *net.UDPConn
	wg   sync.WaitGroup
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
	l := &NSTATListener{conn: c}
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
			for _, line := range strings.FieldsFunc(string(buf[:n]), func(r rune) bool { return r == '\n' || r == '\r' }) {
				m, ok := ParseNSTAT(line)
				if !ok {
					continue
				}
				for k, v := range m {
					sink.Gauge("ps2.client."+k, v, "session:"+sess)
				}
			}
		}
	}()
	return l, nil
}

// Addr is the bound address.
func (l *NSTATListener) Addr() net.Addr { return l.conn.LocalAddr() }

// Close stops the listener.
func (l *NSTATListener) Close() { l.conn.Close(); l.wg.Wait() }
