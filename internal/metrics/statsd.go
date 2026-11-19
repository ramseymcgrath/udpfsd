// Package metrics emits DogStatsD metrics over UDP and forwards the PS2's
// NSTAT lines. Emission is fire-and-forget: it never blocks the transport
// and errors are only counted.
package metrics

import (
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Sink receives metrics. Implementations must not block.
type Sink interface {
	Gauge(name string, v float64, tags ...string)
	Count(name string, v int64, tags ...string)
	Histogram(name string, v float64, tags ...string)
}

type nop struct{}

func (nop) Gauge(string, float64, ...string)     {}
func (nop) Count(string, int64, ...string)       {}
func (nop) Histogram(string, float64, ...string) {}

// Nop returns a Sink that discards everything.
func Nop() Sink { return nop{} }

// Statsd is a Sink writing DogStatsD text datagrams ("name:v|g|#tag:val").
type Statsd struct {
	conn   *net.UDPConn
	errors atomic.Uint64
}

// NewStatsd connects a UDP socket to addr. addr should be an IP:port: a
// hostname is resolved once here, and host-network containers cannot use
// Docker DNS names.
func NewStatsd(addr string) (Sink, error) {
	a, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	c, err := net.DialUDP("udp", nil, a)
	if err != nil {
		return nil, err
	}
	return &Statsd{conn: c}, nil
}

// Errors is the number of failed sends so far.
func (s *Statsd) Errors() uint64 { return s.errors.Load() }

func (s *Statsd) send(name, val, typ string, tags []string) {
	var b strings.Builder
	b.WriteString(name)
	b.WriteByte(':')
	b.WriteString(val)
	b.WriteByte('|')
	b.WriteString(typ)
	if len(tags) > 0 {
		b.WriteString("|#")
		b.WriteString(strings.Join(tags, ","))
	}
	// Datagram writes rarely block, but a full socket buffer could stall the
	// caller (request_ms is emitted from the worker), so bound each write.
	s.conn.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
	if _, err := s.conn.Write([]byte(b.String())); err != nil {
		s.errors.Add(1)
	}
}

func fmtF(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

func (s *Statsd) Gauge(name string, v float64, tags ...string) { s.send(name, fmtF(v), "g", tags) }
func (s *Statsd) Count(name string, v int64, tags ...string) {
	s.send(name, strconv.FormatInt(v, 10), "c", tags)
}
func (s *Statsd) Histogram(name string, v float64, tags ...string) {
	s.send(name, fmtF(v), "h", tags)
}
