package udprdma2

import (
	"bytes"
	"reflect"
	"testing"
)

func TestHelloGolden(t *testing.T) {
	got := MarshalHello(Hello{ServiceID: 0xF5F7, Version: 2, SessionID: 0xA1B2C3D4, MaxPayload: 1408, PadLen: 4})
	want := []byte{
		0x00, 0x00,
		0xF7, 0xF5, 0x02, 0x00, 0xD4, 0xC3, 0xB2, 0xA1, 0x80, 0x05,
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00,
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got % x\nwant % x", got, want)
	}
	ack := MarshalHello(Hello{Ack: true, ServiceID: ServiceID, Version: Version, Flags: 1})
	if ack[0] != 0x01 || ack[1] != 0x00 {
		t.Fatalf("hello_ack base % x", ack[:2])
	}
}

func TestDataGolden(t *testing.T) {
	app := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	pl := []byte{0xAA, 0xBB, 0xCC, 0xDD}
	got := MarshalData(Data{Seq: 0x123, RequestID: 7, Offset: 2816, HdrWords: 2, Flags: FlagFIRST, AppHdr: app, Payload: pl})
	want := []byte{
		0x32, 0x12,
		0x07, 0x00, 0x00, 0x00,
		0x00, 0x0B, 0x00, 0x00,
		0x04, 0x00,
		0x02, 0x02,
	}
	want = append(want, app...)
	want = append(want, pl...)
	if !bytes.Equal(got, want) {
		t.Fatalf("got % x\nwant % x", got, want)
	}
	if !bytes.Equal(got[DataHdrLen+8:], pl) {
		t.Fatal("payload not at 14+8")
	}
}

func TestAckGolden(t *testing.T) {
	got := MarshalAck(Ack{Cum: 0x0102, Rwnd: 0x0304, SackLo: 0x11223344, SackHi: 0x55667788})
	want := []byte{
		0x03, 0x00,
		0x02, 0x01, 0x04, 0x03,
		0x44, 0x33, 0x22, 0x11,
		0x88, 0x77, 0x66, 0x55,
		0x00, 0x00,
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got % x\nwant % x", got, want)
	}
}

func TestRoundTrip(t *testing.T) {
	h := Hello{ServiceID: ServiceID, Version: Version, SessionID: 9, MaxPayload: 1280, Flags: 1, ServerWindow: 512, Epoch: 0x42, PadLen: 8}
	for _, ack := range []bool{false, true} {
		h.Ack = ack
		typ, seq, v, err := Parse(MarshalHello(h))
		if err != nil || seq != 0 || !reflect.DeepEqual(v, h) {
			t.Fatalf("hello ack=%v: %v %v %+v", ack, typ, err, v)
		}
		if (typ == TypeHelloAck) != ack {
			t.Fatalf("type %d", typ)
		}
	}
	d := Data{Seq: 4095, RequestID: 0xADBEEF, Epoch: 0xDE, Offset: 123456, HdrWords: 1, Flags: FlagFIRST | FlagFIN, AppHdr: []byte{9, 8, 7, 6}, Payload: []byte("hello")}
	typ, seq, v, err := Parse(MarshalData(d))
	if err != nil || typ != TypeData || seq != 4095 || !reflect.DeepEqual(v, d) {
		t.Fatalf("data: %v %v %v %+v", typ, seq, err, v)
	}
	d2 := Data{Seq: 1, RequestID: 2}
	_, _, v, err = Parse(MarshalData(d2))
	if err != nil || v.(Data).RequestID != 2 || len(v.(Data).Payload) != 0 {
		t.Fatalf("empty data: %v %+v", err, v)
	}
	a := Ack{Cum: 77, Rwnd: 1024, SackLo: 5, SackHi: 6, Epoch: 0x9C}
	typ, seq, v, err = Parse(MarshalAck(a))
	if err != nil || typ != TypeAck || seq != 0 || !reflect.DeepEqual(v, a) {
		t.Fatalf("ack: %v %v %+v", err, seq, v)
	}
}

func TestParseShort(t *testing.T) {
	pkts := [][]byte{
		MarshalHello(Hello{ServiceID: ServiceID, Version: Version, PadLen: 4}),
		MarshalData(Data{Seq: 1, Flags: FlagFIRST, AppHdr: make([]byte, 8), Payload: make([]byte, 16)}),
		MarshalAck(Ack{}),
	}
	for _, p := range pkts {
		for n := 0; n < len(p); n++ {
			// must not panic; hello pad is not validated so only require no panic there
			_, _, _, err := Parse(p[:n])
			if n < 22 && err == nil {
				t.Fatalf("len %d of type %d parsed without error", n, p[0]&0xF)
			}
			if p[0]&0xF == TypeData && err == nil {
				t.Fatalf("truncated data len %d parsed", n)
			}
			if p[0]&0xF == TypeAck && err == nil {
				t.Fatalf("truncated ack len %d parsed", n)
			}
		}
	}
	if _, _, _, err := Parse([]byte{0x0F, 0}); err == nil {
		t.Fatal("unknown type accepted")
	}
	// data_len claims more than present
	bad := MarshalData(Data{Payload: make([]byte, 4)})
	bad[10] = 0xFF
	if _, _, _, err := Parse(bad); err == nil {
		t.Fatal("oversized data_len accepted")
	}
}

func TestSeqWrap(t *testing.T) {
	if !SeqLess(4095, 0) {
		t.Error("4095<0")
	}
	if SeqLess(0, 4095) {
		t.Error("0<4095")
	}
	if SeqAdd(4095, 1) != 0 {
		t.Error("add wrap")
	}
	if SeqAdd(0, -1) != 4095 {
		t.Error("add neg")
	}
	if !SeqLess(0, 2047) {
		t.Error("0<2047")
	}
	if SeqLess(0, 2049) {
		t.Error("0<2049")
	}
	if SeqLess(0, 2048) || SeqLess(2048, 0) {
		t.Error("half-window boundary")
	}
	if SeqLess(5, 5) {
		t.Error("5<5")
	}
}

func FuzzParse(f *testing.F) {
	f.Add(MarshalHello(Hello{ServiceID: ServiceID, Version: Version, PadLen: 4}))
	f.Add(MarshalData(Data{Seq: 3, Flags: FlagFIRST, AppHdr: make([]byte, 4), Payload: []byte("x")}))
	f.Add(MarshalAck(Ack{Cum: 1}))
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _, _, _ = Parse(b)
	})
}

func TestParseAppHdrRequiresFirst(t *testing.T) {
	p := MarshalData(Data{Flags: FlagFIRST, AppHdr: make([]byte, 8), Payload: []byte{1}})
	p[13] = 0 // clear FIRST
	if _, _, _, err := Parse(p); err == nil {
		t.Fatal("app header without FIRST accepted")
	}
}

func TestMarshalDataPanics(t *testing.T) {
	cases := map[string]Data{
		"unaligned":   {Flags: FlagFIRST, AppHdr: make([]byte, 6)},
		"too long":    {Flags: FlagFIRST, AppHdr: make([]byte, 64)},
		"no FIRST":    {AppHdr: make([]byte, 4)},
		"big payload": {Payload: make([]byte, 65536)},
		"request_id":  {RequestID: 1 << 24},
	}
	for name, d := range cases {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", name)
				}
			}()
			MarshalData(d)
		}()
	}
}

func TestEpochGolden(t *testing.T) {
	h := MarshalHello(Hello{ServiceID: 0xF5F7, Version: 2, SessionID: 0xA1B2C3D4, MaxPayload: 1408, Epoch: 0x7F, PadLen: 4})
	wantH := []byte{
		0x00, 0x00,
		0xF7, 0xF5, 0x02, 0x00, 0xD4, 0xC3, 0xB2, 0xA1, 0x80, 0x05,
		0x00, 0x00, 0x00, 0x00, 0x7F, 0x00, 0x04, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00,
	}
	if !bytes.Equal(h, wantH) {
		t.Fatalf("hello got % x\nwant % x", h, wantH)
	}
	d := MarshalData(Data{Seq: 0x123, RequestID: 0x0A0B0C, Epoch: 0xE5, Offset: 2816, Flags: FlagFIN, Payload: []byte{0xAA}})
	wantD := []byte{
		0x32, 0x12,
		0x0C, 0x0B, 0x0A, 0xE5,
		0x00, 0x0B, 0x00, 0x00,
		0x01, 0x00,
		0x00, 0x01,
		0xAA,
	}
	if !bytes.Equal(d, wantD) {
		t.Fatalf("data got % x\nwant % x", d, wantD)
	}
	a := MarshalAck(Ack{Cum: 0x0102, Rwnd: 0x0304, SackLo: 0x11223344, SackHi: 0x55667788, Epoch: 0xB7})
	wantA := []byte{
		0x03, 0x00,
		0x02, 0x01, 0x04, 0x03,
		0x44, 0x33, 0x22, 0x11,
		0x88, 0x77, 0x66, 0x55,
		0xB7, 0x00,
	}
	if !bytes.Equal(a, wantA) {
		t.Fatalf("ack got % x\nwant % x", a, wantA)
	}
	_, _, v, err := Parse(d)
	if err != nil || v.(Data).RequestID != 0x0A0B0C || v.(Data).Epoch != 0xE5 {
		t.Fatalf("parse data epoch: %v %+v", err, v)
	}
}

// R9: an ACK's base-header seq carries the triggering DATA seq.
func TestAckGoldenTriggerSeq(t *testing.T) {
	a := Ack{Seq: 0xABC, Cum: 0x0102, Rwnd: 0x0304, SackLo: 0x11223344, SackHi: 0x55667788, Epoch: 7}
	got := MarshalAck(a)
	want := []byte{
		0xC3, 0xAB,
		0x02, 0x01, 0x04, 0x03,
		0x44, 0x33, 0x22, 0x11,
		0x88, 0x77, 0x66, 0x55,
		0x07, 0x00,
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got % x\nwant % x", got, want)
	}
	typ, seq, v, err := Parse(got)
	if err != nil || typ != TypeAck || seq != 0xABC || !reflect.DeepEqual(v, a) {
		t.Fatalf("parse: %v %d %#x %+v", err, typ, seq, v)
	}
}
