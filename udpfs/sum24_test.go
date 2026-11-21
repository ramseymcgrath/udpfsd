package udpfs

import "testing"

// Known answers shared with the PS2 side (neutrino test_rapath.c
// test_sum24_vectors).
func TestSum24Vectors(t *testing.T) {
	d := make([]byte, 4096)
	for i := range d {
		d[i] = byte(i*7 + 3)
	}
	for _, tc := range []struct {
		n    int
		want uint32
	}{{4096, 0x215ae5}, {4093, 0x21661f}, {0, 0xFFFFFF}} {
		if got := Sum24(d[:tc.n]); got != tc.want {
			t.Errorf("Sum24(%d bytes) = %#x, want %#x", tc.n, got, tc.want)
		}
	}
	b := PackResultReplySum(4096, d)
	if b[0] != byte(MsgResultReply) || b[1] != 0xe5 || b[2] != 0x5a || b[3] != 0x21 || b[4] != 0 || b[5] != 0x10 {
		t.Errorf("PackResultReplySum = % x", b)
	}
}
