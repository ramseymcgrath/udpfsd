package udpfsd2

import (
	"bytes"
	"encoding/binary"
	"sync"

	"github.com/pcm720/udpfsd/udpfs"
)

// MaxRead is the largest READ/BREAD reply payload: udprdma2.MaxMessage
// minus the 60-byte app header allowance, i.e. 1 MiB. Larger requests get
// an -EINVAL reply.
const MaxRead = 1 << 20

var le = binary.LittleEndian

// reply is one UDPFS reply: the fixed struct goes in the v2 app header,
// the variable part (file bytes, DREAD name) in the message data.
type reply struct {
	hdr, data []byte
}

func splitReply(b []byte, fixed int) reply {
	if len(b) <= fixed {
		return reply{hdr: b}
	}
	return reply{hdr: b[:fixed], data: b[fixed:]}
}

// errReply is the reply to request type t carrying a negative errno code.
func errReply(t udpfs.MsgType, code int32) reply {
	switch t {
	case udpfs.MsgOpenReq:
		return reply{hdr: udpfs.PackOpenReply(code, udpfs.StatInfo{})}
	case udpfs.MsgCloseReq:
		return reply{hdr: udpfs.PackCloseReply(code)}
	case udpfs.MsgWriteReq, udpfs.MsgBwriteReq:
		return reply{hdr: udpfs.PackWriteDone(code)}
	case udpfs.MsgLseekReq:
		return reply{hdr: udpfs.PackLseekReply(-1)}
	case udpfs.MsgDreadReq:
		return splitReply(udpfs.PackDreadReply(code, "", udpfs.StatInfo{}), 48)
	case udpfs.MsgGetstatReq:
		return reply{hdr: udpfs.PackGetstatReply(code, udpfs.StatInfo{})}
	}
	return reply{hdr: udpfs.PackResultReply(code)}
}

// msgType is the UDPFS type of a request (first byte of the app header, or
// of the data for a client that sends everything in the data part).
func msgType(hdr, data []byte) udpfs.MsgType {
	if len(hdr) > 0 {
		return udpfs.MsgType(hdr[0])
	}
	if len(data) > 0 {
		return udpfs.MsgType(data[0])
	}
	return 0
}

// isMutating reports whether a request changes server state, so re-executing
// a re-issued copy would be wrong. Their replies go in the dedupe ring, and
// at most one may be outstanding per session (R13).
// Offset READ/BREAD and GETSTAT are re-executed instead.
func isMutating(t udpfs.MsgType, hdrLen int) bool {
	switch t {
	case udpfs.MsgReadReq:
		return hdrLen < readReqV2Len // legacy READ moves the file position
	case udpfs.MsgBreadReq, udpfs.MsgGetstatReq:
		return false
	}
	return true
}

const (
	readReqV2Len  = 20 // READ_REQ + u64 offset
	writeReqV2Len = 20 // WRITE_REQ + u64 offset
)

// handleEntry tracks a server-wide handle. Handle numbers are global (the
// EE loader opens files and hands the handles to the in-game module, which
// runs its own session), so any session may use any handle. owners is
// every session (peer) that opened or used the handle; idle GC of a peer
// removes it from owners and the handle is closed only when no owner is
// left. Keying by *peer (not session_id) keeps a GC'd session from closing
// handles of a new session that reuses its session_id.
type handleEntry struct {
	path   string
	flag   int
	isDir  bool
	refs   int
	owners map[*peer]struct{}
}

type handleTable struct {
	mu sync.Mutex
	m  map[int32]*handleEntry
}

// use validates handle h for peer p and records p as an owner. Handle 0 is
// the block device and always passes (the backend rejects it if there is
// none); any other handle must have been opened through this server.
func (t *handleTable) use(h int32, p *peer) bool {
	if h == udpfs.BlockDeviceHandle {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.m[h]
	if e == nil {
		return false
	}
	e.owners[p] = struct{}{}
	return true
}

// execute runs one request for peer p and builds its reply.
func (s *Server) execute(p *peer, hdr, data []byte) reply {
	t := msgType(hdr, data)
	// fixed is the request struct. Path-bearing requests may spill the
	// path into the data part, so those parse hdr+data as one buffer;
	// WRITE/BWRITE data is never copied.
	fixed := hdr
	if len(fixed) == 0 {
		fixed = data
	}
	withPath := func() []byte {
		if len(hdr) == 0 || len(data) == 0 {
			return fixed
		}
		return append(append(make([]byte, 0, len(hdr)+len(data)), hdr...), data...)
	}
	fsys := s.cfg.FS
	handle := func(at int) (int32, bool) {
		if len(fixed) < at+4 {
			return 0, false
		}
		h := int32(le.Uint32(fixed[at:]))
		return h, s.handles.use(h, p)
	}
	switch t {
	case udpfs.MsgOpenReq:
		return s.handleOpen(p, withPath())
	case udpfs.MsgCloseReq:
		if len(fixed) < 8 {
			return errReply(t, -udpfs.EINVAL)
		}
		return reply{hdr: udpfs.PackCloseReply(s.closeHandle(int32(le.Uint32(fixed[4:]))))}
	case udpfs.MsgReadReq:
		if len(fixed) < 12 {
			return errReply(t, -udpfs.EINVAL)
		}
		h, ok := handle(4)
		if !ok {
			return errReply(t, -udpfs.EBADF)
		}
		return s.handleRead(h, hdr, fixed)
	case udpfs.MsgWriteReq:
		if len(hdr) < 12 {
			return errReply(t, -udpfs.EINVAL)
		}
		h, ok := handle(4)
		if !ok {
			return errReply(t, -udpfs.EBADF)
		}
		return s.handleWrite(h, hdr, data)
	case udpfs.MsgBreadReq:
		if len(fixed) < 16 {
			return errReply(t, -udpfs.EINVAL)
		}
		h, ok := handle(4)
		if !ok {
			return errReply(t, -udpfs.EBADF)
		}
		count := int(le.Uint16(fixed[2:]))
		sector := int64(le.Uint32(fixed[12:]))<<32 | int64(le.Uint32(fixed[8:]))
		if err := fsys.CheckSectors(h, sector, count, false); err != nil {
			return errReply(t, -udpfs.ErrnoOf(err))
		}
		ss := fsys.SectorSize(h)
		r := s.readAt(h, sector*int64(ss), count*ss)
		if fixed[1]&udpfs.BreadWantSum != 0 && len(r.data) > 0 {
			r.hdr = udpfs.PackResultReplySum(int32(len(r.data)), r.data)
		}
		return r
	case udpfs.MsgBwriteReq:
		if len(hdr) < 16 {
			return errReply(t, -udpfs.EINVAL)
		}
		h, ok := handle(4)
		if !ok {
			return errReply(t, -udpfs.EBADF)
		}
		count := int(le.Uint16(hdr[2:]))
		sector := int64(le.Uint32(hdr[12:]))<<32 | int64(le.Uint32(hdr[8:]))
		ss := fsys.SectorSize(h)
		if count*ss != len(data) {
			return errReply(t, -udpfs.EINVAL)
		}
		if err := fsys.CheckSectors(h, sector, count, true); err != nil {
			return errReply(t, -udpfs.ErrnoOf(err))
		}
		return s.writeAt(h, sector*int64(ss), data)
	case udpfs.MsgLseekReq:
		if len(fixed) < 16 {
			return errReply(t, -udpfs.EINVAL)
		}
		h, ok := handle(4)
		if !ok {
			return errReply(t, -udpfs.EBADF)
		}
		off := int64(le.Uint32(fixed[12:]))<<32 | int64(le.Uint32(fixed[8:]))
		pos, err := fsys.Lseek(h, off, int(fixed[1]))
		if err != nil {
			return errReply(t, -udpfs.EIO)
		}
		return reply{hdr: udpfs.PackLseekReply(pos)}
	case udpfs.MsgDreadReq:
		if len(fixed) < 8 {
			return errReply(t, -udpfs.EINVAL)
		}
		h, ok := handle(4)
		if !ok {
			return errReply(t, -udpfs.EBADF)
		}
		ok, name, st, err := fsys.Dread(h)
		switch {
		case err != nil:
			return errReply(t, -udpfs.ErrnoOf(err))
		case !ok:
			return splitReply(udpfs.PackDreadReply(0, "", udpfs.StatInfo{}), 48)
		}
		return splitReply(udpfs.PackDreadReply(1, name, st), 48)
	case udpfs.MsgGetstatReq:
		path, ok := pathAt(withPath(), 4)
		if !ok {
			return errReply(t, -udpfs.EINVAL)
		}
		st, err := fsys.Getstat(path)
		if err != nil {
			return errReply(t, -udpfs.ErrnoOf(err))
		}
		return reply{hdr: udpfs.PackGetstatReply(0, st)}
	case udpfs.MsgMkdirReq, udpfs.MsgRemoveReq, udpfs.MsgRmdirReq:
		path, ok := pathAt(withPath(), 4)
		if !ok {
			return errReply(t, -udpfs.EINVAL)
		}
		var err error
		switch t {
		case udpfs.MsgMkdirReq:
			err = fsys.Mkdir(path)
		case udpfs.MsgRemoveReq:
			err = fsys.Remove(path)
		default:
			err = fsys.Rmdir(path)
		}
		if err != nil {
			return errReply(t, -udpfs.ErrnoOf(err))
		}
		return reply{hdr: udpfs.PackResultReply(0)}
	}
	return errReply(t, -udpfs.EINVAL)
}

func pathAt(b []byte, at int) (string, bool) {
	if len(b) < at {
		return "", false
	}
	p := b[at:]
	if i := bytes.IndexByte(p, 0); i >= 0 {
		p = p[:i]
	}
	return string(p), true
}

// handleCurrency is implemented by an FS that can tell whether an open
// handle still refers to the file now at its path (fs.Backend does).
type handleCurrency interface {
	HandleIsCurrent(handle int32, path string) bool
}

func (s *Server) handleOpen(p *peer, full []byte) reply {
	if len(full) < 8 {
		return errReply(udpfs.MsgOpenReq, -udpfs.EINVAL)
	}
	path, _ := pathAt(full, 8)
	isDir := full[1] != 0
	flag := udpfs.OSFlags(le.Uint16(full[2:]))

	t := &s.handles
	if !isDir {
		// A file another session holds with the same flags is shared rather
		// than reopened: the EE loader's handles live on in the game's
		// session, and a rebooted console must be able to reopen its VMC
		// while the old session still holds it open for writing.
		// Only while the path still names the file the handle holds: one
		// replaced on disk since (re-signed manifest, re-synced file) is
		// opened anew, or the new session reads the old contents.
		cur, _ := s.cfg.FS.(handleCurrency)
		t.mu.Lock()
		for h, e := range t.m {
			if _, mine := e.owners[p]; !e.isDir && e.path == path && e.flag == flag && !mine &&
				(cur == nil || cur.HandleIsCurrent(h, path)) {
				e.refs++
				e.owners[p] = struct{}{}
				t.mu.Unlock()
				st, _ := s.cfg.FS.Getstat(path)
				return reply{hdr: udpfs.PackOpenReply(h, st)}
			}
		}
		t.mu.Unlock()
	}
	h, st, err := s.cfg.FS.Open(path, flag, isDir)
	if err != nil {
		return reply{hdr: udpfs.PackOpenReply(-udpfs.ErrnoOf(err), st)}
	}
	if h > udpfs.BlockDeviceHandle {
		t.mu.Lock()
		t.m[h] = &handleEntry{path: path, flag: flag, isDir: isDir, refs: 1, owners: map[*peer]struct{}{p: {}}}
		t.mu.Unlock()
	}
	return reply{hdr: udpfs.PackOpenReply(h, st)}
}

// closeHandle handles CLOSE: the handle is closed when its last open is.
// A handle this server does not know is -EBADF (never passed to the FS,
// which may have reused the slot for another file).
func (s *Server) closeHandle(h int32) int32 {
	if h == udpfs.BlockDeviceHandle {
		return 0
	}
	t := &s.handles
	t.mu.Lock()
	e := t.m[h]
	if e == nil {
		t.mu.Unlock()
		return -udpfs.EBADF
	}
	e.refs--
	if e.refs > 0 {
		t.mu.Unlock()
		return 0
	}
	delete(t.m, h)
	t.mu.Unlock()
	if err := s.cfg.FS.Close(h); err != nil {
		return -udpfs.ErrnoOf(err)
	}
	return 0
}

// releasePeer removes p from every handle's owners (session idle GC,
// eviction) and closes the handles nobody else owns. R27: a handle whose
// last owner goes away passes to every live session from the same client
// IP instead of closing. The EE loader's session (udpfs_ioman) opens the
// ISO and the VMC and then goes quiet once the game runs; the in-game
// session (udpfs_fhi) may not touch the VMC for longer than IdleTTL, and
// the next save must not hit -EBADF. So a handle stays open while any live
// session from the owning IP exists. s.mu is held across the transfer so a
// live session is not dropped (and released) half way through it.
func (s *Server) releasePeer(p *peer) {
	ip := p.addr.Load().IP
	t := &s.handles
	var hs []int32
	s.mu.Lock()
	var heirs []*peer
	for _, q := range s.peers {
		if q != p && q.addr.Load().IP.Equal(ip) {
			heirs = append(heirs, q)
		}
	}
	t.mu.Lock()
	for h, e := range t.m {
		if _, ok := e.owners[p]; !ok {
			continue
		}
		delete(e.owners, p)
		if len(e.owners) == 0 {
			if len(heirs) > 0 {
				for _, q := range heirs {
					e.owners[q] = struct{}{}
				}
				continue
			}
			hs = append(hs, h)
			delete(t.m, h)
		}
	}
	t.mu.Unlock()
	s.mu.Unlock()
	for _, h := range hs {
		s.cfg.FS.Close(h)
	}
}

func (s *Server) handleRead(h int32, hdr, fixed []byte) reply {
	size := le.Uint32(fixed[8:])
	if len(hdr) >= readReqV2Len {
		off := int64(le.Uint64(hdr[12:]))
		return s.readAt(h, off, int(min(size, MaxRead+1)))
	}
	// Legacy READ at the handle's file position.
	if size > MaxRead {
		return errReply(udpfs.MsgReadReq, -udpfs.EINVAL)
	}
	buf := make([]byte, size)
	n, b, err := s.cfg.FS.Read(h, size, buf)
	if err != nil {
		return errReply(udpfs.MsgReadReq, -udpfs.ErrnoOf(err))
	}
	return reply{hdr: udpfs.PackResultReply(int32(n)), data: b[:n]}
}

func (s *Server) readAt(h int32, off int64, n int) reply {
	if n < 0 || n > MaxRead || off < 0 {
		return errReply(udpfs.MsgReadReq, -udpfs.EINVAL)
	}
	buf := make([]byte, n)
	got, err := s.cfg.FS.ReadAt(h, off, buf)
	if err != nil {
		return errReply(udpfs.MsgReadReq, -udpfs.ErrnoOf(err))
	}
	return reply{hdr: udpfs.PackResultReply(int32(got)), data: buf[:got]}
}

func (s *Server) handleWrite(h int32, hdr, data []byte) reply {
	if int(le.Uint32(hdr[8:])) != len(data) {
		return errReply(udpfs.MsgWriteReq, -udpfs.EINVAL)
	}
	if len(hdr) >= writeReqV2Len {
		return s.writeAt(h, int64(le.Uint64(hdr[12:])), data)
	}
	n, err := s.cfg.FS.WriteCur(h, data)
	if err != nil {
		return errReply(udpfs.MsgWriteReq, -udpfs.ErrnoOf(err))
	}
	s.stats.writesApplied.Add(1)
	return reply{hdr: udpfs.PackWriteDone(int32(n))}
}

func (s *Server) writeAt(h int32, off int64, data []byte) reply {
	if off < 0 {
		return errReply(udpfs.MsgWriteReq, -udpfs.EINVAL)
	}
	n, err := s.cfg.FS.WriteAt(h, off, data)
	if err != nil {
		return errReply(udpfs.MsgWriteReq, -udpfs.ErrnoOf(err))
	}
	s.stats.writesApplied.Add(1)
	return reply{hdr: udpfs.PackWriteDone(int32(n))}
}
