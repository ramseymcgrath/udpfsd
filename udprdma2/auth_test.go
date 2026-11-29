package udprdma2

import (
	"encoding/hex"
	"strings"
	"testing"
)

var (
	testKey = []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	testDev = DeviceID{0x00, 0x15, 0xc1, 0x12, 0x34, 0x56}
)

func testHello() []byte {
	return MarshalHello(Hello{ServiceID: ServiceID, Version: Version, SessionID: 0x12345678,
		MaxPayload: 1280, Epoch: 200, PadLen: 1280 - 8})
}

// The same vector as the PS2 client's host test (neutrino
// iop/udpfs/tests/host/test_auth.c): both sides must produce this tag.
func TestSignHelloVector(t *testing.T) {
	p := testHello()
	if err := SignHello(p, testKey, testDev); err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(p[22+8 : 22+24]); got != "1a67a9ba43e12b0a73616f792c5fbe5d" {
		t.Fatalf("tag %s", got)
	}
	if len(p) != 14+1280 {
		t.Fatalf("signing changed the length to %d", len(p))
	}
	typ, _, v, err := Parse(p)
	if err != nil || typ != TypeHello || v.(Hello).Flags != HelloFlagAuth {
		t.Fatalf("parse: %v %v %+v", err, typ, v)
	}
	id, ok := HelloDevice(p)
	if !ok || id != testDev || id.String() != "00:15:c1:12:34:56" {
		t.Fatalf("device %v %v", id, ok)
	}
	if !VerifyHello(p, testKey) {
		t.Fatal("does not verify")
	}
}

func TestVerifyHelloRejects(t *testing.T) {
	if VerifyHello(testHello(), testKey) {
		t.Fatal("unsigned HELLO verified")
	}
	other := append([]byte{}, testKey...)
	other[15] ^= 1
	// every signed byte matters: header fields, device id, tag
	for _, off := range []int{6, 10, 12, 16, 18, 22, 27, 30, 45} {
		p := testHello()
		SignHello(p, testKey, testDev)
		p[off] ^= 0x10
		if VerifyHello(p, testKey) {
			t.Fatalf("verified with byte %d changed", off)
		}
	}
	p := testHello()
	SignHello(p, testKey, testDev)
	if VerifyHello(p, other) {
		t.Fatal("verified with another key")
	}
	if VerifyHello(p[:40], testKey) {
		t.Fatal("verified a truncated packet")
	}
	if err := SignHello(make([]byte, 30), testKey, testDev); err == nil {
		t.Fatal("signed a packet with no room")
	}
	if err := SignHello(testHello(), testKey[:8], testDev); err == nil {
		t.Fatal("signed with a short key")
	}
}

func TestParseKeys(t *testing.T) {
	ks, err := ParseKeys(strings.NewReader(`
# consoles
00:15:c1:12:34:56  000102030405060708090a0b0c0d0e0f  # living room
00-15-C1-AA-BB-CC  ffffffffffffffffffffffffffffffff
`))
	if err != nil || len(ks) != 2 {
		t.Fatalf("%v %v", ks, err)
	}
	if hex.EncodeToString(ks[testDev]) != "000102030405060708090a0b0c0d0e0f" {
		t.Fatalf("key %x", ks[testDev])
	}
	for _, bad := range []string{
		"00:15:c1:12:34:56",      // no key
		"00:15:c1:12:34:56 abcd", // short key
		"nonsense 000102030405060708090a0b0c0d0e0f",
		"00:15:c1:12:34:56 000102030405060708090a0b0c0d0e0f extra",
		"00:15:c1:12:34:56 000102030405060708090a0b0c0d0e0f\n00:15:C1:12:34:56 000102030405060708090a0b0c0d0e0f",
	} {
		if _, err := ParseKeys(strings.NewReader(bad)); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}

func TestParseKeysAnyDevice(t *testing.T) {
	ks, err := ParseKeys(strings.NewReader(`
00:15:c1:12:34:56  000102030405060708090a0b0c0d0e0f
*                  ffffffffffffffffffffffffffffffff  # anyone
`))
	if err != nil || len(ks) != 2 {
		t.Fatalf("%v %v", ks, err)
	}
	// a device with its own line keeps its own key
	if hex.EncodeToString(ks.Lookup(testDev)) != "000102030405060708090a0b0c0d0e0f" {
		t.Fatalf("own key %x", ks.Lookup(testDev))
	}
	if hex.EncodeToString(ks.Lookup(DeviceID{1, 2, 3, 4, 5, 6})) != "ffffffffffffffffffffffffffffffff" {
		t.Fatal("no shared key for an unlisted device")
	}
	if (KeySet{testDev: {1}}).Lookup(DeviceID{1, 2, 3, 4, 5, 6}) != nil {
		t.Fatal("unlisted device got a key without a * line")
	}
	if _, err := ParseKeys(strings.NewReader("* 000102030405060708090a0b0c0d0e0f\n* 000102030405060708090a0b0c0d0e0f")); err == nil {
		t.Fatal("accepted two * lines")
	}
}
