package udprdma2

import (
	"math"
	"sync"
	"time"
)

// BBR-lite congestion control: a simplified BBR (v1) model. The sender
// estimates the bottleneck bandwidth (BtlBw, the max delivery rate over the
// last bbrBwRounds rounds) and the path's minimum RTT, paces at gain*BtlBw
// and caps the window at bbrCwndGain*BtlBw*MinRTT (the BDP plus headroom).
//
// Why not loss-driven AIMD: at 1% random loss and ~160 ms RTT, Mathis'
// bound for an AIMD sender is ~1408 B/0.16 s * 1.22/sqrt(0.01) ~ 107 KB/s,
// far below the 1.35 MB/s goal. Random loss is no congestion signal here;
// the delivery rate is. Loss matters in three cases:
//   - a loss with nothing delivered since the previous loss (an RTO, or a
//     peer that is not accepting DATA, e.g. an unposted reply buffer) drops
//     the window to min until the next ACK delivers something; the model
//     (BtlBw, MinRTT) is kept, so the window recovers on the first ACK
//     instead of collapsing for good;
//   - in startup, a loss while the RTT has risen well above MinRTT (the
//     queue is full) ends startup at once instead of after three more
//     overshooting rounds;
//   - a round losing more than 10% of its packets (first losses, reported
//     by the Session through DeliverySampler.OnLost) while the sender
//     offered at least half of BtlBw caps BtlBw at that round's delivery
//     rate (BBRv2-style guard): the path got slower.
//
// BtlBw never falls because of app-limited rounds (R10): they carry the
// current maximum forward in the max filter. Full rounds store their real
// sample, so a stale maximum expires after bbrBwRounds full rounds; the
// loss guard handles a drop seen only through app-limited rounds. Pacing
// never goes below max(initial window / SRTT, 200 packets/s).
//
// Modes: startup (pacing gain 2.885, window += acked per ACK, until BtlBw
// stops growing 25% per round for 3 rounds), drain (one round at 1/2.885
// to empty the startup queue), probe-bw (gains 1.25, 0.75, then 1 x 6,
// one per round). A round is one delivery-rate sample interval: at least
// MinRTT of ACKs.

const (
	bbrStartupGain = 2.885
	// bbrCwndGain is 4, not BBR's 2: the Session's window bounds the span
	// seq-una (wire spec), not packets in flight. With a 64-packet SACK a
	// hole holds una for at least an RTT, holes beyond cum+64 are found one
	// RTT after the previous one is filled, and at 1% loss the span runs at
	// 2-3x the packets actually in flight. Pacing, not the window, keeps
	// the bottleneck queue short.
	bbrCwndGain   = 4.0
	bbrBwRounds   = 10
	bbrMinRTTWin  = 10 * time.Second
	bbrFullBwGrow = 1.25
	bbrFullBwCnt  = 3
	// Startup ends on a loss when the round's lowest RTT exceeds
	// MinRTT*bbrQueueRTT + bbrQueueSlack (a standing queue, not jitter).
	bbrQueueRTT   = 1.25
	bbrQueueSlack = 10 * time.Millisecond
	// bbrMinRound floors the round (sample interval) and the RTT term of the
	// BDP. On a LAN the path RTT is far below host scheduling and ACK
	// delays (delayed ACKs, timer slack), so sub-ms rounds give noisy rate
	// samples and a sub-ms BDP would starve the window.
	bbrMinRound = 10 * time.Millisecond
	// Loss guard: >10% first-time loss in a round (at least bbrLossMin
	// packets) caps BtlBw at that round's delivery rate (with the
	// bottleneck overflowing, that is its rate). Random loss of 1-2% never
	// trips it.
	bbrLossThresh  = 0.10
	bbrLossMin     = 3
	bbrLossOffered = 0.5
	// Pacing floor: max(initial window / SRTT, bbrMinPace) packets/s (R10).
	bbrMinPace = 200.0
)

var bbrCycle = [...]float64{1.25, 0.75, 1, 1, 1, 1, 1, 1}

type bbrMode int

const (
	bbrStartup bbrMode = iota
	bbrDrain
	bbrProbeBW
)

// BBRLite implements CongestionControl. Create it with NewBBRLite.
type BBRLite struct {
	mu            sync.Mutex
	min, max      int
	now           func() time.Time
	mode          bbrMode
	cwnd          int // startup window
	minRTT        time.Duration
	minRTTAt      time.Time
	roundMinRTT   time.Duration // lowest RTT sample in the current round
	sampleStart   time.Time
	sampleAcked   int
	roundLost     int
	roundSent     int
	roundAppLim   bool
	srtt          time.Duration // smoothed RTT (pacing floor, idle detection)
	initial       int
	bw            [bbrBwRounds]float64 // delivery-rate samples, packets/s
	rounds        int
	fullBw        float64
	fullCnt       int
	cycle         int
	ackedSinceLos int
	stalled       bool // loss with nothing delivered since the previous loss
}

// NewBBRLite returns a BBR-lite controller with the given initial window
// (packets; 16 recommended), floor and ceiling (the Session additionally
// clamps to MaxWindow and the peer's rwnd).
func NewBBRLite(initial, min, max int) *BBRLite {
	return newBBRLite(initial, min, max, time.Now)
}

func newBBRLite(initial, min, max int, now func() time.Time) *BBRLite {
	if min < 1 {
		min = 1
	}
	if max < min {
		max = min
	}
	c := &BBRLite{min: min, max: max, now: now, cwnd: initial, initial: initial}
	c.cwnd = c.clamp(initial)
	return c
}

func (c *BBRLite) clamp(w int) int {
	if w < c.min {
		return c.min
	}
	if w > c.max {
		return c.max
	}
	return w
}

func (c *BBRLite) btlBw() float64 {
	var m float64
	for _, v := range c.bw {
		if v > m {
			m = v
		}
	}
	return m
}

// round is the delivery-rate sample interval: MinRTT, at least bbrMinRound.
func (c *BBRLite) round() time.Duration {
	if c.minRTT < bbrMinRound {
		return bbrMinRound
	}
	return c.minRTT
}

// bdp is the estimated bandwidth-delay product in packets (0 if unknown).
func (c *BBRLite) bdp() float64 { return c.btlBw() * c.round().Seconds() }

func (c *BBRLite) OnAck(acked int, rtt time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.ackedSinceLos += acked
	c.stalled = false
	if rtt > 0 {
		if c.srtt == 0 {
			c.srtt = rtt
		} else {
			c.srtt += (rtt - c.srtt) / 8
		}
		if c.roundMinRTT == 0 || rtt < c.roundMinRTT {
			c.roundMinRTT = rtt
		}
		if c.minRTT == 0 || rtt <= c.minRTT {
			c.minRTT, c.minRTTAt = rtt, now
		} else if now.Sub(c.minRTTAt) > bbrMinRTTWin {
			// Expired (the path may have changed): take the lowest sample
			// of the current round rather than whatever sample comes next.
			c.minRTT, c.minRTTAt = c.roundMinRTT, now
		}
	}
	if c.mode == bbrStartup {
		w := c.cwnd + acked
		if b := c.bdp(); b > 0 {
			if lim := int(math.Ceil(bbrStartupGain * b)); w > lim {
				w = max(c.cwnd, lim) // never grow past the cap, never shrink
			}
		}
		c.cwnd = c.clamp(w)
	}
}

// OnDelivered (DeliverySampler) feeds the delivery-rate samples: packets
// that reached the peer per interval of at least MinRTT. It is preferred to
// counting newly ACKed packets, which arrive in bursts whenever cum jumps
// over a filled hole and would overstate the bottleneck rate.
//
// Every round takes a slot of the max filter (so maxima expire after
// bbrBwRounds rounds), but app-limited rounds (appLimited: the sender's
// queue was empty at some ACK of the round) store max(sample, BtlBw): an
// application trickle says nothing about the path and must not drag BtlBw
// down (R10). Only full rounds store a lower sample, and only the loss
// guard lowers BtlBw at once: a round with more than bbrLossThresh
// first-time loss (at least bbrLossMin packets) in which the sender
// offered at least half of BtlBw caps every slot at that round's delivery
// rate (with the bottleneck overflowing, that is its rate) and ends
// startup. A trickle with a few losses offers far less than BtlBw and
// cannot trip it.
//
// Samples spanning more than 4 SRTT are idle-polluted and dropped; OnIdle
// (nothing outstanding) restarts the interval.
func (c *BBRLite) OnDelivered(n int, appLimited bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if c.sampleStart.IsZero() {
		c.sampleStart = now
		return
	}
	c.sampleAcked += n
	c.roundAppLim = c.roundAppLim || appLimited
	el := now.Sub(c.sampleStart)
	if c.minRTT == 0 || el < c.round() {
		return
	}
	if c.srtt > 0 && el > 4*max(c.srtt, c.round()) {
		c.restartSample(now)
		return
	}
	bw := float64(c.sampleAcked) / el.Seconds()
	cur := c.btlBw()
	stored := bw
	if c.roundAppLim && bw < cur {
		stored = cur
	}
	c.bw[c.rounds%bbrBwRounds] = stored
	c.rounds++
	offered := float64(c.roundSent) / el.Seconds()
	if lost := c.roundLost; lost >= bbrLossMin && float64(lost) > bbrLossThresh*float64(lost+c.sampleAcked) &&
		offered >= bbrLossOffered*cur {
		for i := range c.bw {
			c.bw[i] = math.Min(c.bw[i], bw)
		}
		if c.mode == bbrStartup {
			c.mode = bbrDrain
		}
	}
	appLim := c.roundAppLim
	c.restartSample(now)
	c.endRound(appLim)
	c.roundMinRTT = 0
}

func (c *BBRLite) restartSample(now time.Time) {
	c.sampleStart, c.sampleAcked, c.roundLost, c.roundSent, c.roundAppLim = now, 0, 0, 0, false
}

// OnSent (DeliverySampler) counts packets transmitted (new or resent).
func (c *BBRLite) OnSent(n int) {
	c.mu.Lock()
	c.roundSent += n
	c.mu.Unlock()
}

// OnIdle (DeliverySampler): nothing is outstanding; the next sample starts
// with the next ACK instead of spanning the idle gap.
func (c *BBRLite) OnIdle() {
	c.mu.Lock()
	c.restartSample(time.Time{})
	c.mu.Unlock()
}

func (c *BBRLite) endRound(appLimited bool) {
	switch c.mode {
	case bbrStartup:
		if appLimited { // a trickle cannot show whether the pipe is full
			break
		}
		if bw := c.btlBw(); bw >= c.fullBw*bbrFullBwGrow {
			c.fullBw, c.fullCnt = bw, 0
		} else if c.fullCnt++; c.fullCnt >= bbrFullBwCnt {
			c.mode = bbrDrain
		}
	case bbrDrain:
		c.mode, c.cycle = bbrProbeBW, 2
	case bbrProbeBW:
		c.cycle = (c.cycle + 1) % len(bbrCycle)
	}
}

// OnLost (DeliverySampler) counts first-time losses for the loss guard.
func (c *BBRLite) OnLost(n int) {
	c.mu.Lock()
	c.roundLost += n
	c.mu.Unlock()
}

func (c *BBRLite) OnLoss() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ackedSinceLos == 0 {
		c.stalled = true
	}
	c.ackedSinceLos = 0
	if c.mode == bbrStartup && c.minRTT > 0 && c.roundMinRTT > 0 &&
		float64(c.roundMinRTT) > float64(c.minRTT)*bbrQueueRTT+float64(bbrQueueSlack) {
		c.mode = bbrDrain
	}
}

func (c *BBRLite) Window() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stalled {
		return c.min
	}
	if c.mode == bbrStartup {
		return c.cwnd
	}
	return c.clamp(int(math.Ceil(bbrCwndGain * c.bdp())))
}

// PacingRate is gain*BtlBw in packets/s, at least max(initial window /
// SRTT, 200/s), or 0 (unpaced) before the first RTT sample.
func (c *BBRLite) PacingRate() float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	bw := c.btlBw()
	if bw == 0 {
		if c.minRTT == 0 {
			return 0
		}
		bw = float64(c.cwnd) / c.minRTT.Seconds()
	}
	var r float64
	switch c.mode {
	case bbrStartup:
		r = bbrStartupGain * bw
	case bbrDrain:
		r = bw / bbrStartupGain
	default:
		r = bbrCycle[c.cycle] * bw
	}
	floor := bbrMinPace
	if rtt := c.srtt; rtt > 0 {
		floor = math.Max(floor, float64(c.initial)/rtt.Seconds())
	}
	return math.Max(r, floor)
}

// state reports mode, BtlBw and MinRTT (tests).
func (c *BBRLite) state() (bbrMode, float64, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mode, c.btlBw(), c.minRTT
}
