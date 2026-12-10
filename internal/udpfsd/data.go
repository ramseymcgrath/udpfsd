package udpfsd

import (
	"errors"
	"log"
	"net"
	"time"

	"github.com/pcm720/udpfsd/udpfs"
	"github.com/pcm720/udpfsd/udprdma"
)

func (s *Server) dataHandler() {
	defer s.wg.Done()

	_ = s.dataConn.SetReadBuffer(1 << 20)
	_ = s.dataConn.SetWriteBuffer(1 << 20)
	buf := make([]byte, 2048)
	for {
		n, addr, err := s.dataConn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				log.Printf("udpfsd/data: connection has been closed")
				return
			}
			if s.verbose {
				log.Printf("udpfsd/data: read error: %v", err)
			}
			continue
		}
		if n < 6 {
			// UDPFS data packet must be at least 6 bytes long
			continue
		}
		s.handleData(buf[:n], addr)
	}
}

// maxPeers caps v1 sessions. Each one can hold a 128 KiB read buffer plus
// up to 3 MB of retransmit slots.
const maxPeers = 64

func (s *Server) handleData(data []byte, addr *net.UDPAddr) {
	if !s.allowed(addr) {
		return
	}
	key := addr.AddrPort()
	s.Lock()
	c, ok := s.cMap[key]
	full := !ok && len(s.cMap) >= maxPeers
	s.Unlock()
	if full {
		if s.verbose {
			log.Printf("udpfsd/data: [%s]: dropped, %d peers already connected", addr, maxPeers)
		}
		return
	}
	if !ok {
		conn := s.dataConn
		writeTo := func(a *net.UDPAddr, payload []byte) {
			_, _ = conn.WriteToUDPAddrPort(payload, a.AddrPort())
		}
		c = &peer{
			udpfs.NewConnection(
				udprdma.NewSession(*addr, writeTo, newUDPBatchWriter(conn)),
				s.fs,
				s.owners,
				s.verbose,
				s.logMetrics,
			),
			time.Now(),
		}
	}

	payload, err := c.GetUDPRDMASession().ProcessDataPacket(data)
	if err != nil {
		if !ok {
			// Only a valid packet creates a session.
			c.Close()
		}
		if s.verbose {
			log.Printf("udpfsd/data: [%s]: %v", addr, err)
		}
		return
	}

	s.Lock()
	if !ok {
		log.Printf("[%s]: creating new connection", addr)
		s.cMap[key] = c
	}
	c.lastSeen = time.Now()
	s.Unlock()

	if payload != nil {
		c.HandlePayload(addr, payload)
	}
}
