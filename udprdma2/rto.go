package udprdma2

import "time"

const (
	rtoMin     = 150 * time.Millisecond
	rtoMax     = 3 * time.Second
	rtoInitial = time.Second // before the first RTT sample (RFC 6298)
)

// rto is the retransmission timeout estimator: RTO = SRTT + 4*RTTVAR
// (RFC 6298 gains), doubled per consecutive timeout, clamped to
// [rtoMin, rtoMax]. Karn's rule is the caller's job: only sample packets
// that were never retransmitted. A sample clears the backoff.
type rto struct {
	srtt, rttvar time.Duration
	has          bool
	shift        uint
}

func (r *rto) sample(rtt time.Duration) {
	if rtt < 0 {
		rtt = 0
	}
	if !r.has {
		r.srtt, r.rttvar, r.has = rtt, rtt/2, true
	} else {
		d := r.srtt - rtt
		if d < 0 {
			d = -d
		}
		r.rttvar = (3*r.rttvar + d) / 4
		r.srtt = (7*r.srtt + rtt) / 8
	}
	r.shift = 0
}

func (r *rto) base() time.Duration {
	if !r.has {
		return rtoInitial
	}
	return r.srtt + 4*r.rttvar
}

func (r *rto) get() time.Duration {
	v := r.base()
	if v < rtoMin {
		v = rtoMin
	}
	for i := uint(0); i < r.shift && v < rtoMax; i++ {
		v *= 2
	}
	if v > rtoMax {
		v = rtoMax
	}
	return v
}

// backoff doubles the timeout (up to the cap) after a retransmission timeout.
func (r *rto) backoff() {
	if r.get() < rtoMax {
		r.shift++
	}
}
