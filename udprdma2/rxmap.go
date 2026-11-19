package udprdma2

import "errors"

// maxIncoming bounds the size of a message assembled for Incoming() (no
// posted buffer). Packets that would grow a message past it are dropped
// un-ACKed.
const maxIncoming = 16 << 20

var errTooLarge = errors.New("udprdma2: incoming message too large")

// rxSeq tracks which sequence numbers of the peer's DATA stream have been
// received. cum is the highest seq received in order; got[s] is set for
// seqs received above cum (cleared again as cum passes them).
type rxSeq struct {
	cum uint16
	got [seqMask + 1]bool
	ooo int // number of got[] entries set (received above cum)
}

const (
	rxNew     = iota // inside the window, not yet received
	rxDup            // at/below cum, or already received: re-ACK
	rxOutside        // too far ahead (> MaxWindow past cum): drop silently
)

func (r *rxSeq) check(s uint16) int {
	d := (s - r.cum) & seqMask
	switch {
	case d == 0 || d >= 2048:
		return rxDup
	case d > MaxWindow:
		return rxOutside
	case r.got[s]:
		return rxDup
	}
	return rxNew
}

// mark records s (which check reported rxNew) and advances cum.
func (r *rxSeq) mark(s uint16) {
	r.got[s] = true
	r.ooo++
	for n := SeqAdd(r.cum, 1); r.got[n]; n = SeqAdd(n, 1) {
		r.got[n] = false
		r.ooo--
		r.cum = n
	}
}

// sack returns the bitmap of seqs cum+1+i (i in 0..63) received.
func (r *rxSeq) sack() (lo, hi uint32) {
	if r.ooo == 0 {
		return 0, 0
	}
	for i := 0; i < 64; i++ {
		if r.got[SeqAdd(r.cum, 1+i)] {
			if i < 32 {
				lo |= 1 << i
			} else {
				hi |= 1 << (i - 32)
			}
		}
	}
	return lo, hi
}

// rxMsg assembles one message of the peer's DATA stream, either into a
// buffer posted with PostRecv or into a growing buffer for Incoming().
// Packets land at their offset as they arrive, in any order; completion is
// FIRST seen, FIN seen, and every byte up to FIN's end received.
type rxMsg struct {
	id     uint32
	posted bool
	ch     chan RecvResult // posted only

	buf  []byte // posted: caller's data buffer; incoming: assembled data
	hdr  []byte // posted: caller's header buffer; incoming: copy of AppHdr
	hdrN int

	first bool
	end   int // data length from the FIN packet; -1 until FIN seen
	got   int // data bytes received (each seq is counted once)
	err   error
}

func (m *rxMsg) resetProgress() {
	m.first, m.end, m.got, m.hdrN, m.err = false, -1, 0, 0, nil
	if !m.posted {
		m.buf, m.hdr = m.buf[:0], nil
	}
}

// place copies d's header and data into the message. For an incoming
// message it returns errTooLarge (packet must be dropped un-ACKed) instead of
// growing past maxIncoming. A posted buffer that is too small records
// ErrShortBuffer in the result but still accepts the packet.
func (m *rxMsg) place(d Data) error {
	off, n := int(d.Offset), len(d.Payload)
	if !m.posted {
		need := off + n
		if need > maxIncoming || off < 0 {
			return errTooLarge
		}
		if need > len(m.buf) {
			if need > cap(m.buf) {
				c := 2 * cap(m.buf)
				if c < need {
					c = need
				}
				nb := make([]byte, need, c)
				copy(nb, m.buf)
				m.buf = nb
			} else {
				m.buf = m.buf[:need]
			}
		}
	}
	if d.Flags&FlagFIRST != 0 {
		m.first = true
		if m.posted {
			m.hdrN = copy(m.hdr, d.AppHdr)
			if m.hdrN < len(d.AppHdr) {
				m.err = ErrShortBuffer
			}
		} else {
			m.hdr = append([]byte(nil), d.AppHdr...)
			m.hdrN = len(m.hdr)
		}
	}
	if d.Flags&FlagFIN != 0 {
		m.end = off + n
	}
	if off+n > len(m.buf) {
		m.err = ErrShortBuffer
		if off < len(m.buf) {
			copy(m.buf[off:], d.Payload)
		}
	} else {
		copy(m.buf[off:], d.Payload)
	}
	m.got += n
	return nil
}

func (m *rxMsg) complete() bool { return m.first && m.end >= 0 && m.got >= m.end }
