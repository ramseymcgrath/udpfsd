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
//	blackhole <ms> [both|up|down]
//	                   drop everything for <ms> (default both directions;
//	                   down = server -> client only)
//	drophelloack <n>   drop the next n HELLO_ACKs (server -> client)
//	drophelloackfor <ms>
//	                   drop every HELLO_ACK for <ms>, counted from the
//	                   first HELLO_ACK after this command
//	stats              reply with link counters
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
	reorder := flag.Float64("reorder", 0, "probability a packet is delayed past its successor (per direction)")
	maxSize := flag.Int("max-size", 0, "drop datagrams larger than this many UDP payload bytes (0 = no limit)")
	seed := flag.Int64("seed", 1, "random seed")
	flag.Parse()

	ld := listen(*listenDisc)
	ldata := listen(*listenData)
	up := listen("127.0.0.1:0")
	sDisc := resolve(*serverDisc)
	sData := resolve(*serverData)

	var client atomic.Pointer[net.UDPAddr]
	var holeUp, holeDown atomic.Int64 // blackhole deadlines (UnixNano) per direction
	var oversize, holed, ackDropped atomic.Uint64
	var dropAcks atomic.Int64             // HELLO_ACKs still to drop
	var dropForMs, dropUntil atomic.Int64 // armed window length; window end (UnixNano)
	blocked := func(n int, hole *atomic.Int64) bool {
		if time.Now().UnixNano() < hole.Load() {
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
		return linkemu.Config{Delay: *delay, Jitter: *jitter, Loss: *loss, Reorder: *reorder, RateBps: *rate, QueueLen: *queue, Seed: s}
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
			if blocked(n, &holeUp) {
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
			if blocked(n, &holeDown) {
				continue
			}
			// Base header: low 4 bits of the first byte are the type (1 = HELLO_ACK).
			if n >= 2 && buf[0]&0xF == 1 {
				now := time.Now().UnixNano()
				if ms := dropForMs.Swap(0); ms > 0 {
					dropUntil.Store(now + ms*int64(time.Millisecond))
					log.Printf("linkproxy: HELLO_ACK drop window of %d ms starts", ms)
				}
				if now < dropUntil.Load() || (dropAcks.Load() > 0 && dropAcks.Add(-1) >= 0) {
					ackDropped.Add(1)
					log.Printf("linkproxy: dropped a HELLO_ACK")
					continue
				}
			}
			downlink.Send(append([]byte{tag}, buf[:n]...))
		}
	}()

	stats := func() string {
		u, d := uplink.Stats(), downlink.Stats()
		return fmt.Sprintf("up sent=%d dropped=%d delivered=%d; down sent=%d dropped=%d delivered=%d; oversize=%d blackholed=%d hello_acks_dropped=%d",
			u.Sent, u.Dropped, u.Delivered, d.Sent, d.Dropped, d.Delivered, oversize.Load(), holed.Load(), ackDropped.Load())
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
				case (len(f) == 2 || len(f) == 3) && f[0] == "blackhole":
					dir := "both"
					if len(f) == 3 {
						dir = f[2]
					}
					if ms, err := strconv.Atoi(f[1]); err == nil && (dir == "both" || dir == "up" || dir == "down") {
						until := time.Now().Add(time.Duration(ms) * time.Millisecond).UnixNano()
						if dir != "down" {
							holeUp.Store(until)
						}
						if dir != "up" {
							holeDown.Store(until)
						}
						log.Printf("linkproxy: blackhole %d ms (%s)", ms, dir)
						reply = "ok"
					}
				case len(f) == 2 && f[0] == "drophelloack":
					if k, err := strconv.Atoi(f[1]); err == nil {
						dropAcks.Store(int64(k))
						log.Printf("linkproxy: dropping the next %d HELLO_ACK(s)", k)
						reply = "ok"
					}
				case len(f) == 2 && f[0] == "drophelloackfor":
					if ms, err := strconv.Atoi(f[1]); err == nil {
						dropForMs.Store(int64(ms))
						log.Printf("linkproxy: dropping HELLO_ACKs for %d ms from the next one", ms)
						reply = "ok"
					}
				case len(f) == 1 && f[0] == "stats":
					reply = stats()
				}
				ctl.WriteToUDP([]byte(reply), a)
			}
		}()
	}
	log.Printf("linkproxy: disc %s data %s -> server %s / %s (delay %v jitter %v loss %v reorder %v rate %d max-size %d)",
		ld.LocalAddr(), ldata.LocalAddr(), sDisc, sData, *delay, *jitter, *loss, *reorder, *rate, *maxSize)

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
