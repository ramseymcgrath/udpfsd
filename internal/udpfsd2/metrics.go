package udpfsd2

import (
	"fmt"
	"net"
	"time"
)

// NSTATAddr is the bound NSTAT listener address, or nil when disabled.
func (s *Server) NSTATAddr() net.Addr {
	if s.nstat == nil {
		return nil
	}
	return s.nstat.Addr()
}

// sessionForIP maps a source IP (port ignored) to the hex session id of a
// live session from that IP; the most recently active one if several.
func (s *Server) sessionForIP(ip net.IP) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var best *peer
	for _, p := range s.peers {
		if a := p.addr.Load(); a != nil && a.IP.Equal(ip) {
			if best == nil || p.lastRx.Load() > best.lastRx.Load() {
				best = p
			}
		}
	}
	if best == nil {
		return "", false
	}
	return fmt.Sprintf("%08x", best.id), true
}

func (p *peer) setTags(a *net.UDPAddr) {
	t := []string{fmt.Sprintf("session:%08x", p.id), "peer:" + a.IP.String()}
	p.tagCache.Store(&t)
}

func (p *peer) tags() []string { return *p.tagCache.Load() }

// emitMetrics runs per session: gauges and count deltas every MetricsEvery,
// and one udpfsd.stall per episode of more than StallAfter without progress
// while requests are outstanding. Sink calls are fire-and-forget UDP writes.
func (p *peer) emitMetrics() {
	defer p.wg.Done()
	sink := p.srv.cfg.Metrics
	t := time.NewTicker(p.srv.cfg.MetricsEvery)
	defer t.Stop()
	var prev struct {
		retx, sent, tx, rebinds uint64
	}
	var marker uint64
	lastProgress := time.Now()
	stalled := false
	for {
		select {
		case <-t.C:
		case <-p.sess.Done():
			return
		case <-p.ctx.Done():
			return
		}
		tags := p.tags()
		st := p.sess.Stats()
		sink.Gauge("udpfsd.srtt_ms", float64(st.SRTT.Microseconds())/1000, tags...)
		sink.Gauge("udpfsd.cwnd", float64(p.cc.Window()), tags...)
		p.mu.Lock()
		depth, outstanding := len(p.fifo), len(p.pending)
		p.mu.Unlock()
		sink.Gauge("udpfsd.queue_depth", float64(depth), tags...)

		// loss_ratio = retransmits / (retransmits + first transmissions)
		// over the tick, so it lies in [0, 1].
		dRetx, dSent := st.Retransmits-prev.retx, st.DataSent-prev.sent
		if total := dRetx + dSent; total > 0 {
			sink.Gauge("udpfsd.loss_ratio", float64(dRetx)/float64(total), tags...)
		} else {
			sink.Gauge("udpfsd.loss_ratio", 0, tags...)
		}
		if dRetx > 0 {
			sink.Count("udpfsd.retransmits", int64(dRetx), tags...)
		}
		if tx := p.txBytes.Load(); tx > prev.tx {
			sink.Count("udpfsd.tx_bytes", int64(tx-prev.tx), tags...)
			prev.tx = tx
		}
		if rb := p.rebinds.Load(); rb > prev.rebinds {
			sink.Count("udpfsd.rebinds", int64(rb-prev.rebinds), tags...)
			prev.rebinds = rb
		}
		prev.retx, prev.sent = st.Retransmits, st.DataSent

		// Progress is ACKs from the client or requests executed. Sending
		// or retransmitting is not progress: a blackholed client is
		// retransmitted to forever.
		m := st.AcksRecv + p.completed.Load()
		if m != marker || outstanding == 0 {
			marker, lastProgress, stalled = m, time.Now(), false
		} else if !stalled && time.Since(lastProgress) > p.srv.cfg.StallAfter {
			stalled = true
			sink.Count("udpfsd.stall", 1, tags...)
		}
	}
}
