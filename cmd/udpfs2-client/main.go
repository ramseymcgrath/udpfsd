// Command udpfs2-client is the UDPFS v2 reference client: it fetches a file
// from a v2 server with pipelined reads and reports goodput, for testing a
// deployed server over a real path.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/pcm720/udpfsd/udpfs"
	"github.com/pcm720/udpfsd/udpfs2client"
)

func main() {
	server := flag.String("server", "127.0.0.1:62976", "server discovery address")
	chunk := flag.Int("chunk", 64<<10, "bytes per READ")
	depth := flag.Int("depth", 4, "outstanding READs")
	size := flag.Int64("size", 0, "bytes to read (0 = whole file)")
	out := flag.String("o", "", "write the data here (default: discard)")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: udpfs2-client [flags] <path>\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}
	// A fresh random session id per run (wire spec: random per boot). A
	// fixed id would take over another client's session and handles.
	sid := udpfs2client.NewSessionID()
	fmt.Printf("session_id %08x\n", sid)
	c, err := udpfs2client.Dial(*server, sid, udpfs2client.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	h, err := c.Open(flag.Arg(0), udpfs.Flag_ReadOnly)
	if err != nil {
		log.Fatalf("open: %v", err)
	}
	var w *os.File
	if *out != "" {
		if w, err = os.Create(*out); err != nil {
			log.Fatal(err)
		}
		defer w.Close()
	}
	t0 := time.Now()
	var total int64
	var q []<-chan udpfs2client.ReadResult
	var off int64
	eof := false
	for !eof || len(q) > 0 {
		for !eof && len(q) < *depth && (*size == 0 || off < *size) {
			q = append(q, c.ReadAsync(h, off, *chunk))
			off += int64(*chunk)
		}
		if *size != 0 && off >= *size {
			eof = true
		}
		if len(q) == 0 {
			break
		}
		r := <-q[0]
		q = q[1:]
		if r.Err != nil {
			log.Fatalf("read at %d: %v", total, r.Err)
		}
		if w != nil {
			w.Write(r.Data)
		}
		total += int64(len(r.Data))
		if len(r.Data) < *chunk {
			eof = true
		}
	}
	d := time.Since(t0)
	st := c.Stats()
	fmt.Printf("%d bytes in %v (%.2f MB/s), resumes %d, reissued %d\n", total, d.Round(time.Millisecond), float64(total)/d.Seconds()/1e6, st.Resumes, st.Reissued)
}
