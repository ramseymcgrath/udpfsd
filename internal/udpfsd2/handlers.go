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

// isMutating reports whether a request changes server state, so re-executing
// a re-issued copy would be wrong. Their replies go in the dedupe ring.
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
// runs its own session), so any session may use any handle; the owner is
// the session that used it last and is the one whose idle GC closes it.
type handleEntry struct {
	path  string
	flag  int
	isDir bool
	refs  int
	owner uint32
}

type handleTable struct {
	mu sync.Mutex
	m  map[int32]*handleEntry
}

func (t *handleTable) touch(h int32, owner uint32) {
	t.mu.Lock()
	if e := t.m[h]; e != nil {
		e.owner = owner
	}
	t.mu.Unlock()
}

// execute runs one request for session sid and builds its reply.
func (s *Server) execute(sid uint32, hdr, data []byte) reply {
	// Requests whose fixed part does not fit the app header (none today)
	// or clients that put everything in the data part are both accepted:
	// path-bearing requests are parsed from hdr+data.
	full := hdr
	if len(data) > 0 {
		full = append(append(make([]byte, 0, len(hdr)+len(data)), hdr...), data...)
	}
	if len(full) == 0 {
		return reply{hdr: udpfs.PackResultReply(-udpfs.EINVAL)}
	}
	fsys := s.cfg.FS
	switch udpfs.MsgType(full[0]) {
	case udpfs.MsgOpenReq:
		return s.handleOpen(sid, full)
	case udpfs.MsgCloseReq:
		if len(full) < 8 {
			return reply{hdr: udpfs.PackCloseReply(-udpfs.EINVAL)}
		}
		return reply{hdr: udpfs.PackCloseReply(s.closeHandle(int32(le.Uint32(full[4:]))))}
	case udpfs.MsgReadReq:
		return s.handleRead(sid, hdr, full)
	case udpfs.MsgWriteReq:
		return s.handleWrite(sid, hdr, data)
	case udpfs.MsgBreadReq:
		if len(full) < 16 {
			return reply{hdr: udpfs.PackResultReply(-udpfs.EINVAL)}
		}
		count := int(le.Uint16(full[2:]))
		h := int32(le.Uint32(full[4:]))
		sector := int64(le.Uint32(full[12:]))<<32 | int64(le.Uint32(full[8:]))
		s.handles.touch(h, sid)
		return s.readAt(h, sector*int64(fsys.SectorSize(h)), count*fsys.SectorSize(h))
	case udpfs.MsgBwriteReq:
		if len(hdr) < 16 {
			return reply{hdr: udpfs.PackWriteDone(-udpfs.EINVAL)}
		}
		count := int(le.Uint16(hdr[2:]))
		h := int32(le.Uint32(hdr[4:]))
		sector := int64(le.Uint32(hdr[12:]))<<32 | int64(le.Uint32(hdr[8:]))
		ss := fsys.SectorSize(h)
		if count*ss != len(data) {
			return reply{hdr: udpfs.PackWriteDone(-udpfs.EINVAL)}
		}
		s.handles.touch(h, sid)
		return s.writeAt(h, sector*int64(ss), data)
	case udpfs.MsgLseekReq:
		if len(full) < 16 {
			return reply{hdr: udpfs.PackLseekReply(-1)}
		}
		h := int32(le.Uint32(full[4:]))
		off := int64(le.Uint32(full[12:]))<<32 | int64(le.Uint32(full[8:]))
		s.handles.touch(h, sid)
		pos, err := fsys.Lseek(h, off, int(full[1]))
		if err != nil {
			return reply{hdr: udpfs.PackLseekReply(-1)}
		}
		return reply{hdr: udpfs.PackLseekReply(pos)}
	case udpfs.MsgDreadReq:
		if len(full) < 8 {
			return splitReply(udpfs.PackDreadReply(-udpfs.EINVAL, "", udpfs.StatInfo{}), 48)
		}
		h := int32(le.Uint32(full[4:]))
		s.handles.touch(h, sid)
		ok, name, st, err := fsys.Dread(h)
		switch {
		case err != nil:
			return splitReply(udpfs.PackDreadReply(-udpfs.ErrnoOf(err), "", udpfs.StatInfo{}), 48)
		case !ok:
			return splitReply(udpfs.PackDreadReply(0, "", udpfs.StatInfo{}), 48)
		}
		return splitReply(udpfs.PackDreadReply(1, name, st), 48)
	case udpfs.MsgGetstatReq:
		path, ok := pathAt(full, 4)
		if !ok {
			return reply{hdr: udpfs.PackGetstatReply(-udpfs.EINVAL, udpfs.StatInfo{})}
		}
		st, err := fsys.Getstat(path)
		if err != nil {
			return reply{hdr: udpfs.PackGetstatReply(-udpfs.ErrnoOf(err), udpfs.StatInfo{})}
		}
		return reply{hdr: udpfs.PackGetstatReply(0, st)}
	case udpfs.MsgMkdirReq, udpfs.MsgRemoveReq, udpfs.MsgRmdirReq:
		path, ok := pathAt(full, 4)
		if !ok {
			return reply{hdr: udpfs.PackResultReply(-udpfs.EINVAL)}
		}
		var err error
		switch udpfs.MsgType(full[0]) {
		case udpfs.MsgMkdirReq:
			err = fsys.Mkdir(path)
		case udpfs.MsgRemoveReq:
			err = fsys.Remove(path)
		default:
			err = fsys.Rmdir(path)
		}
		if err != nil {
			return reply{hdr: udpfs.PackResultReply(-udpfs.ErrnoOf(err))}
		}
		return reply{hdr: udpfs.PackResultReply(0)}
	}
	return reply{hdr: udpfs.PackResultReply(-udpfs.EINVAL)}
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

func (s *Server) handleOpen(sid uint32, full []byte) reply {
	if len(full) < 8 {
		return reply{hdr: udpfs.PackOpenReply(-udpfs.EINVAL, udpfs.StatInfo{})}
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
		t.mu.Lock()
		for h, e := range t.m {
			if !e.isDir && e.path == path && e.flag == flag && e.owner != sid {
				e.refs++
				e.owner = sid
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
		t.m[h] = &handleEntry{path: path, flag: flag, isDir: isDir, refs: 1, owner: sid}
		t.mu.Unlock()
	}
	return reply{hdr: udpfs.PackOpenReply(h, st)}
}

func (s *Server) closeHandle(h int32) int32 {
	if h == udpfs.BlockDeviceHandle {
		return 0
	}
	t := &s.handles
	t.mu.Lock()
	if e := t.m[h]; e != nil {
		e.refs--
		if e.refs > 0 {
			t.mu.Unlock()
			return 0
		}
		delete(t.m, h)
	}
	t.mu.Unlock()
	if err := s.cfg.FS.Close(h); err != nil {
		return -udpfs.ErrnoOf(err)
	}
	return 0
}

// closeOwned closes every handle whose owner is sid (session idle GC).
func (s *Server) closeOwned(sid uint32) {
	t := &s.handles
	var hs []int32
	t.mu.Lock()
	for h, e := range t.m {
		if e.owner == sid {
			hs = append(hs, h)
			delete(t.m, h)
		}
	}
	t.mu.Unlock()
	for _, h := range hs {
		s.cfg.FS.Close(h)
	}
}

func (s *Server) handleRead(sid uint32, hdr, full []byte) reply {
	if len(full) < 12 {
		return reply{hdr: udpfs.PackResultReply(-udpfs.EINVAL)}
	}
	h := int32(le.Uint32(full[4:]))
	size := le.Uint32(full[8:])
	s.handles.touch(h, sid)
	if len(hdr) >= readReqV2Len {
		off := int64(le.Uint64(hdr[12:]))
		return s.readAt(h, off, int(min(size, MaxRead+1)))
	}
	// Legacy READ at the handle's file position.
	if size > MaxRead {
		return reply{hdr: udpfs.PackResultReply(-udpfs.EINVAL)}
	}
	buf := make([]byte, size)
	n, b, err := s.cfg.FS.Read(h, size, buf)
	if err != nil {
		return reply{hdr: udpfs.PackResultReply(-udpfs.ErrnoOf(err))}
	}
	return reply{hdr: udpfs.PackResultReply(int32(n)), data: b[:n]}
}

func (s *Server) readAt(h int32, off int64, n int) reply {
	if n < 0 || n > MaxRead || off < 0 {
		return reply{hdr: udpfs.PackResultReply(-udpfs.EINVAL)}
	}
	buf := make([]byte, n)
	got, err := s.cfg.FS.ReadAt(h, off, buf)
	if err != nil {
		return reply{hdr: udpfs.PackResultReply(-udpfs.ErrnoOf(err))}
	}
	return reply{hdr: udpfs.PackResultReply(int32(got)), data: buf[:got]}
}

func (s *Server) handleWrite(sid uint32, hdr, data []byte) reply {
	if len(hdr) < 12 {
		return reply{hdr: udpfs.PackWriteDone(-udpfs.EINVAL)}
	}
	h := int32(le.Uint32(hdr[4:]))
	if int(le.Uint32(hdr[8:])) != len(data) {
		return reply{hdr: udpfs.PackWriteDone(-udpfs.EINVAL)}
	}
	s.handles.touch(h, sid)
	if len(hdr) >= writeReqV2Len {
		return s.writeAt(h, int64(le.Uint64(hdr[12:])), data)
	}
	n, err := s.cfg.FS.WriteCur(h, data)
	if err != nil {
		return reply{hdr: udpfs.PackWriteDone(-udpfs.ErrnoOf(err))}
	}
	s.stats.writesApplied.Add(1)
	return reply{hdr: udpfs.PackWriteDone(int32(n))}
}

func (s *Server) writeAt(h int32, off int64, data []byte) reply {
	if off < 0 {
		return reply{hdr: udpfs.PackWriteDone(-udpfs.EINVAL)}
	}
	n, err := s.cfg.FS.WriteAt(h, off, data)
	if err != nil {
		return reply{hdr: udpfs.PackWriteDone(-udpfs.ErrnoOf(err))}
	}
	s.stats.writesApplied.Add(1)
	return reply{hdr: udpfs.PackWriteDone(int32(n))}
}
