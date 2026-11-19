// Command linkproxy is a UDP proxy between one UDPRDMA v2 client and a v2
// server that emulates a WAN link (internal/linkemu) in both directions.
// It is a test tool: the PS2 client core is integration-tested through it
// (neutrino iop/udpfs/tests/integration).
//
// The client talks to two proxy ports that stand for the server's
// discovery and data sockets; the proxy forwards to the server from one
// upstream socket, so the server sees a single client address, and sends
// server replies back from the matching proxy port (HELLO_ACK and DATA from
// the data port, as the client expects).
//
// A control port accepts text datagrams:
//
//	blackhole <ms>   drop everything in both directions for <ms>
//	stats            reply with link counters
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/pcm720/udpfsd/internal/linkemu"
)

const (
	tagDisc = 0
	tagData = 1
)

func main() {
	listenDisc := flag.String("listen-disc", "127.0.0.1:0", "client-facing address standing for the server discovery socket")
	listenData := flag.String("listen-data", "127.0.0.1:0", "client-facing address standing for the server data socket")
	serverDisc := flag.String("server-disc", "127.0.0.1:62976", "server discovery address")
	serverData := flag.String("server-data", "127.0.0.1:62977", "server data address")
	ctlAddr := flag.String("ctl", "", "control address (blackhole/stats datagrams); empty disables")
	delay := flag.Duration("delay", 0, "one-way delay")
	jitter := flag.Duration("jitter", 0, "one-way jitter (uniform 0..jitter)")
	loss := flag.Float64("loss", 0, "independent loss probability per direction")
	rate := flag.Int64("rate", 0, "serialization rate per direction, bits/s (0 = unlimited)")
	queue := flag.Int("queue", 0, "packets queued behind the rate limiter (0 = unbounded)")
	maxSize := flag.Int("max-size", 0, "drop datagrams larger than this many UDP payload bytes (0 = no limit)")
	seed := flag.Int64("seed", 1, "random seed")
	flag.Parse()

	ld := listen(*listenDisc)
	ldata := listen(*listenData)
	up := listen("127.0.0.1:0")
	sDisc := resolve(*serverDisc)
	sData := resolve(*serverData)

	var client atomic.Pointer[net.UDPAddr]
	var blackholeUntil atomic.Int64
	var oversize, holed atomic.Uint64
	blocked := func(n int) bool {
		if time.Now().UnixNano() < blackholeUntil.Load() {
			holed.Add(1)
			return true
		}
		if *maxSize > 0 && n > *maxSize {
			oversize.Add(1)
			return true
		}
		return false
	}

	cfg := func(s int64) linkemu.Config {
		return linkemu.Config{Delay: *delay, Jitter: *jitter, Loss: *loss, RateBps: *rate, QueueLen: *queue, Seed: s}
	}
	// Uplink: client -> server. The first byte tags the destination socket.
	uplink := linkemu.New(cfg(*seed), func(b []byte) {
		dst := sDisc
		if b[0] == tagData {
			dst = sData
		}
		up.WriteToUDP(b[1:], dst)
	})
	downlink := linkemu.New(cfg(*seed+1), func(b []byte) {
		c := client.Load()
		if c == nil {
			return
		}
		src := ld
		if b[0] == tagData {
			src = ldata
		}
		src.WriteToUDP(b[1:], c)
	})

	fromClient := func(conn *net.UDPConn, tag byte) {
		buf := make([]byte, 65536)
		for {
			n, a, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			client.Store(a)
			if blocked(n) {
				continue
			}
			uplink.Send(append([]byte{tag}, buf[:n]...))
		}
	}
	go fromClient(ld, tagDisc)
	go fromClient(ldata, tagData)
	go func() {
		buf := make([]byte, 65536)
		for {
			n, a, err := up.ReadFromUDP(buf)
			if err != nil {
				return
			}
			tag := byte(tagDisc)
			if a.Port == sData.Port && a.IP.Equal(sData.IP) {
				tag = tagData
			}
			if blocked(n) {
				continue
			}
			downlink.Send(append([]byte{tag}, buf[:n]...))
		}
	}()

	stats := func() string {
		u, d := uplink.Stats(), downlink.Stats()
		return fmt.Sprintf("up sent=%d dropped=%d delivered=%d; down sent=%d dropped=%d delivered=%d; oversize=%d blackholed=%d",
			u.Sent, u.Dropped, u.Delivered, d.Sent, d.Dropped, d.Delivered, oversize.Load(), holed.Load())
	}
	if *ctlAddr != "" {
		ctl := listen(*ctlAddr)
		go func() {
			buf := make([]byte, 512)
			for {
				n, a, err := ctl.ReadFromUDP(buf)
				if err != nil {
					return
				}
				f := strings.Fields(string(buf[:n]))
				reply := "error"
				switch {
				case len(f) == 2 && f[0] == "blackhole":
					if ms, err := strconv.Atoi(f[1]); err == nil {
						blackholeUntil.Store(time.Now().Add(time.Duration(ms) * time.Millisecond).UnixNano())
						log.Printf("linkproxy: blackhole %d ms", ms)
						reply = "ok"
					}
				case len(f) == 1 && f[0] == "stats":
					reply = stats()
				}
				ctl.WriteToUDP([]byte(reply), a)
			}
		}()
	}
	log.Printf("linkproxy: disc %s data %s -> server %s / %s (delay %v jitter %v loss %v rate %d max-size %d)",
		ld.LocalAddr(), ldata.LocalAddr(), sDisc, sData, *delay, *jitter, *loss, *rate, *maxSize)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("linkproxy: %s", stats())
	uplink.Close()
	downlink.Close()
}

func listen(addr string) *net.UDPConn {
	c, err := net.ListenUDP("udp4", resolve(addr))
	if err != nil {
		log.Fatalf("linkproxy: listen %s: %v", addr, err)
	}
	c.SetReadBuffer(4 << 20)
	c.SetWriteBuffer(4 << 20)
	return c
}

func resolve(addr string) *net.UDPAddr {
	a, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		log.Fatalf("linkproxy: bad address %s: %v", addr, err)
	}
	return a
}
