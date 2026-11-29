package udprdma2

import (
	"bufio"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
)

// HELLO authentication. A client that holds a key sets HelloFlagAuth and
// puts an auth block at the start of the HELLO's padding, so a signed HELLO
// is the same size on the wire as an unsigned one:
//
//	device id  8 bytes   the network adapter's MAC, then two zero bytes
//	tag        16 bytes  HMAC-SHA-256(key, 22-byte HELLO header || device id),
//	                     truncated
//
// The server looks the key up by device id, so a key only works from the
// device it was issued to (unless the key file has a "*" line: see
// ParseKeys). Only HELLOs are signed: DATA and ACK are accepted
// from the address a verified HELLO bound the session to.
//
// This keeps strangers out. It is not protection against someone who can
// read the traffic: a recorded HELLO can be replayed from another address
// once its session has expired, and nothing is encrypted.
const (
	HelloFlagAuth = 2 // HELLO flags bit 1 (bit 0 is the HELLO_ACK's resumed)

	AuthIDLen  = 8
	AuthTagLen = 16
	AuthLen    = AuthIDLen + AuthTagLen
	AuthKeyLen = 16
)

// DeviceID identifies a client device: its MAC and two zero bytes.
type DeviceID [AuthIDLen]byte

// DeviceIDFromMAC parses "00:15:c1:12:34:56" (or with dashes).
func DeviceIDFromMAC(s string) (DeviceID, error) {
	var id DeviceID
	mac, err := net.ParseMAC(s)
	if err != nil || len(mac) != 6 {
		return id, fmt.Errorf("udprdma2: %q is not a 6-byte MAC address", s)
	}
	copy(id[:], mac)
	return id, nil
}

func (d DeviceID) String() string { return net.HardwareAddr(d[:6]).String() }

func helloTag(key, hdr []byte, id DeviceID) []byte {
	m := hmac.New(sha256.New, key)
	m.Write(hdr[:helloHdrLen])
	m.Write(id[:])
	return m.Sum(nil)[:AuthTagLen]
}

// SignHello turns the marshaled HELLO pkt into a signed one in place.
func SignHello(pkt, key []byte, id DeviceID) error {
	if len(key) != AuthKeyLen {
		return fmt.Errorf("udprdma2: key must be %d bytes", AuthKeyLen)
	}
	if len(pkt) < helloHdrLen+AuthLen {
		return errors.New("udprdma2: HELLO too short to sign")
	}
	le.PutUint16(pkt[12:], le.Uint16(pkt[12:])|HelloFlagAuth)
	copy(pkt[helloHdrLen:], id[:])
	copy(pkt[helloHdrLen+AuthIDLen:], helloTag(key, pkt, id))
	return nil
}

// HelloDevice returns the device id of a signed HELLO; ok is false when pkt
// carries no auth block.
func HelloDevice(pkt []byte) (id DeviceID, ok bool) {
	if len(pkt) < helloHdrLen+AuthLen || le.Uint16(pkt[12:])&HelloFlagAuth == 0 {
		return id, false
	}
	copy(id[:], pkt[helloHdrLen:])
	return id, true
}

// VerifyHello reports whether pkt is a HELLO signed with key.
func VerifyHello(pkt, key []byte) bool {
	id, ok := HelloDevice(pkt)
	if !ok || len(key) != AuthKeyLen {
		return false
	}
	tag := pkt[helloHdrLen+AuthIDLen : helloHdrLen+AuthLen]
	return hmac.Equal(tag, helloTag(key, pkt, id))
}

// ParseKey decodes a key written as 32 hex digits.
func ParseKey(s string) ([]byte, error) {
	k, err := hex.DecodeString(s)
	if err != nil || len(k) != AuthKeyLen {
		return nil, fmt.Errorf("udprdma2: a key is %d hex digits", 2*AuthKeyLen)
	}
	return k, nil
}

// KeySet maps each allowed device to its key.
type KeySet map[DeviceID][]byte

// AnyDevice is the KeySet entry of a "*" line: its key is accepted from any
// device that has no line of its own. No real device has this id (a device
// id ends in two zero bytes).
var AnyDevice = DeviceID{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

// Lookup returns the key a HELLO from device id must be signed with, or nil
// when the device is not allowed.
func (ks KeySet) Lookup(id DeviceID) []byte {
	if key := ks[id]; key != nil {
		return key
	}
	return ks[AnyDevice]
}

// ParseKeys reads a key file: one device per line, its MAC address then its
// key (32 hex digits), separated by spaces. "*" in place of the MAC gives a
// key that any device may use: simpler to set up, since the MAC a console
// reports (its adapter's own) is not always the one the network shows for
// it. Empty lines and anything after a '#' are ignored.
//
//	00:15:c1:12:34:56  000102030405060708090a0b0c0d0e0f  # living room
//	*                  0f0e0d0c0b0a09080706050403020100  # anyone with this key
func ParseKeys(r io.Reader) (KeySet, error) {
	ks := KeySet{}
	sc := bufio.NewScanner(r)
	for n := 1; sc.Scan(); n++ {
		line := sc.Text()
		if i := strings.IndexByte(line, '#'); i >= 0 {
			line = line[:i]
		}
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		if len(f) != 2 {
			return nil, fmt.Errorf("line %d: want \"<mac> <key>\"", n)
		}
		id := AnyDevice
		if f[0] != "*" {
			var err error
			if id, err = DeviceIDFromMAC(f[0]); err != nil {
				return nil, fmt.Errorf("line %d: %w", n, err)
			}
		}
		key, err := ParseKey(f[1])
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", n, err)
		}
		if _, dup := ks[id]; dup {
			return nil, fmt.Errorf("line %d: %s is listed twice", n, f[0])
		}
		ks[id] = key
	}
	return ks, sc.Err()
}
