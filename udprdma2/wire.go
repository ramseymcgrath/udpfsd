// Package udprdma2 implements the UDPRDMA v2 wire codec (see docs/specs/udprdma-v2-wire.md).
package udprdma2

import (
	"encoding/binary"
	"errors"
)

const (
	ServiceID     = 0xF5F7
	Version       = 2
	DiscoveryPort = 62976
	DataPort      = 62977

	TypeHello    = 0
	TypeHelloAck = 1
	TypeData     = 2
	TypeAck      = 3

	FlagFIN   = 1
	FlagFIRST = 2

	DataHdrLen = 14 // base + data header
	MaxWindow  = 1024
	// MaxRequestID: request_id is 24 bits; the top byte of the DATA u32 at
	// offset 2 carries the session epoch.
	MaxRequestID = 0xFFFFFF

	helloHdrLen = 22 // base + 20
	ackLen      = 16 // base + 14
	seqMask     = 0x0FFF
)

var (
	ErrShort = errors.New("udprdma2: short packet")
	ErrType  = errors.New("udprdma2: unknown type")
	ErrData  = errors.New("udprdma2: data length exceeds packet")
	le       = binary.LittleEndian
)

type Hello struct {
	Ack                bool
	ServiceID, Version uint16
	SessionID          uint32
	MaxPayload, Flags  uint16
	ServerWindow       uint16
	Epoch              uint8 // client-chosen session epoch (byte 16)
	PadLen             uint32
}

type Data struct {
	Seq               uint16
	RequestID, Offset uint32 // RequestID: 24 bits
	Epoch             uint8
	HdrWords, Flags   uint8
	AppHdr, Payload   []byte
}

// Ack is an ACK packet. Seq goes in the base header (R9): the seq of the
// DATA packet that triggered this ACK, or for a delayed/timer ACK the
// highest seq received in the epoch (0 before any DATA). It is not part of
// the DATA sequence space.
type Ack struct {
	Seq            uint16
	Cum, Rwnd      uint16
	SackLo, SackHi uint32
	Epoch          uint8
}

func base(typ uint8, seq uint16) uint16 { return uint16(typ&0xF) | (seq&seqMask)<<4 }

// MarshalHello encodes h followed by PadLen zero bytes.
func MarshalHello(h Hello) []byte {
	b := make([]byte, helloHdrLen+int(h.PadLen))
	t := uint8(TypeHello)
	if h.Ack {
		t = TypeHelloAck
	}
	le.PutUint16(b[0:], base(t, 0))
	le.PutUint16(b[2:], h.ServiceID)
	le.PutUint16(b[4:], h.Version)
	le.PutUint32(b[6:], h.SessionID)
	le.PutUint16(b[10:], h.MaxPayload)
	le.PutUint16(b[12:], h.Flags)
	le.PutUint16(b[14:], h.ServerWindow)
	b[16] = h.Epoch
	// b[17] reserved
	le.PutUint32(b[18:], h.PadLen)
	return b
}

// MarshalData encodes d. data_len is len(Payload); hdr_words is derived from
// len(AppHdr) (HdrWords is ignored). Panics on malformed input, including a
// RequestID wider than 24 bits.
func MarshalData(d Data) []byte {
	if len(d.AppHdr)%4 != 0 || len(d.AppHdr) > 60 {
		panic("udprdma2: AppHdr length must be a multiple of 4 and <= 60")
	}
	if len(d.AppHdr) > 0 && d.Flags&FlagFIRST == 0 {
		panic("udprdma2: AppHdr requires FlagFIRST")
	}
	if len(d.Payload) > 65535 {
		panic("udprdma2: Payload exceeds 65535 bytes")
	}
	if d.RequestID > MaxRequestID {
		panic("udprdma2: RequestID exceeds 24 bits")
	}
	d.HdrWords = uint8(len(d.AppHdr) / 4)
	b := make([]byte, DataHdrLen+len(d.AppHdr)+len(d.Payload))
	le.PutUint16(b[0:], base(TypeData, d.Seq))
	le.PutUint32(b[2:], d.RequestID|uint32(d.Epoch)<<24)
	le.PutUint32(b[6:], d.Offset)
	le.PutUint16(b[10:], uint16(len(d.Payload)))
	b[12] = d.HdrWords
	b[13] = d.Flags
	n := copy(b[DataHdrLen:], d.AppHdr)
	copy(b[DataHdrLen+n:], d.Payload)
	return b
}

func MarshalAck(a Ack) []byte {
	b := make([]byte, ackLen)
	le.PutUint16(b[0:], base(TypeAck, a.Seq))
	le.PutUint16(b[2:], a.Cum)
	le.PutUint16(b[4:], a.Rwnd)
	le.PutUint32(b[6:], a.SackLo)
	le.PutUint32(b[10:], a.SackHi)
	b[14] = a.Epoch
	// b[15] reserved
	return b
}

// Parse decodes a packet. For Data, AppHdr and Payload alias b. Never panics.
func Parse(b []byte) (typ uint8, seq uint16, v any, err error) {
	if len(b) < 2 {
		return 0, 0, nil, ErrShort
	}
	w := le.Uint16(b)
	typ, seq = uint8(w&0xF), w>>4
	switch typ {
	case TypeHello, TypeHelloAck:
		if len(b) < helloHdrLen {
			return typ, seq, nil, ErrShort
		}
		return typ, seq, Hello{
			Ack:          typ == TypeHelloAck,
			ServiceID:    le.Uint16(b[2:]),
			Version:      le.Uint16(b[4:]),
			SessionID:    le.Uint32(b[6:]),
			MaxPayload:   le.Uint16(b[10:]),
			Flags:        le.Uint16(b[12:]),
			ServerWindow: le.Uint16(b[14:]),
			Epoch:        b[16],
			PadLen:       le.Uint32(b[18:]),
		}, nil
	case TypeData:
		if len(b) < DataHdrLen {
			return typ, seq, nil, ErrShort
		}
		d := Data{
			Seq:       seq,
			RequestID: le.Uint32(b[2:]) & MaxRequestID,
			Epoch:     b[5],
			Offset:    le.Uint32(b[6:]),
			HdrWords:  b[12],
			Flags:     b[13],
		}
		if d.HdrWords != 0 && d.Flags&FlagFIRST == 0 {
			return typ, seq, nil, ErrData
		}
		dl := int(le.Uint16(b[10:]))
		hl := int(d.HdrWords) * 4
		if len(b) < DataHdrLen+hl+dl {
			return typ, seq, nil, ErrData
		}
		d.AppHdr = b[DataHdrLen : DataHdrLen+hl : DataHdrLen+hl]
		d.Payload = b[DataHdrLen+hl : DataHdrLen+hl+dl : DataHdrLen+hl+dl]
		return typ, seq, d, nil
	case TypeAck:
		if len(b) < ackLen {
			return typ, seq, nil, ErrShort
		}
		return typ, seq, Ack{
			Seq:    seq,
			Cum:    le.Uint16(b[2:]),
			Rwnd:   le.Uint16(b[4:]),
			SackLo: le.Uint32(b[6:]),
			SackHi: le.Uint32(b[10:]),
			Epoch:  b[14],
		}, nil
	}
	return typ, seq, nil, ErrType
}

// SeqLess reports a < b in 12-bit modular order (half-window 2048).
func SeqLess(a, b uint16) bool {
	d := (b - a) & seqMask
	return d != 0 && d < 2048
}

func SeqAdd(a uint16, n int) uint16 { return uint16(int(a)+n) & seqMask }
