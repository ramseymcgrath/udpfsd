package udpfsd2

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/pcm720/udpfsd/udprdma2"
)

// deviceList is the set of devices that have signed in with the shared
// ("*") key, capped at Config.MaxDevices: once it is full, the shared key
// only works for the devices in it. Kept in Config.DevicesFile, one MAC
// address per line (anything after '#' is a note), so it survives restarts
// and can be edited by hand: delete a line to forget a device.
type deviceList struct {
	mu   sync.Mutex
	max  int
	path string // "" = memory only
	ids  map[udprdma2.DeviceID]string
	seq  []udprdma2.DeviceID // file order
}

func loadDeviceList(path string, max int) (*deviceList, error) {
	d := &deviceList{max: max, path: path, ids: map[udprdma2.DeviceID]string{}}
	if path == "" {
		return d, nil
	}
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return d, d.saveLocked() // fail at start, not at the first console
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		mac, note, _ := strings.Cut(sc.Text(), "#")
		if mac = strings.TrimSpace(mac); mac == "" {
			continue
		}
		id, err := udprdma2.DeviceIDFromMAC(mac)
		if err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, n, err)
		}
		if _, dup := d.ids[id]; !dup {
			d.ids[id] = strings.TrimSpace(note)
			d.seq = append(d.seq, id)
		}
	}
	return d, sc.Err()
}

// admit reports whether dev may use the shared key, adding it while there
// is room.
func (d *deviceList) admit(dev udprdma2.DeviceID, from *net.UDPAddr) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.ids[dev]; ok {
		return true
	}
	if len(d.ids) >= d.max {
		return false
	}
	d.ids[dev] = fmt.Sprintf("first seen %s from %s", time.Now().Format("2006-01-02 15:04"), from.IP)
	d.seq = append(d.seq, dev)
	log.Printf("udpfsd2: new device %s from %s: remembered (%d of %d)", dev, from.IP, len(d.ids), d.max)
	if err := d.saveLocked(); err != nil {
		// Still admitted: it is forgotten at the next restart, and says so.
		log.Printf("udpfsd2: could not save the device list: %v", err)
	}
	return true
}

func (d *deviceList) saveLocked() error {
	if d.path == "" {
		return nil
	}
	var b strings.Builder
	b.WriteString("# Devices allowed to use the shared key (udpfsd -max-devices). Delete a line to forget one.\n")
	for _, id := range d.seq {
		fmt.Fprintf(&b, "%s  # %s\n", id, d.ids[id])
	}
	tmp := d.path + ".tmp"
	if err := os.WriteFile(tmp, []byte(b.String()), 0600); err != nil {
		return err
	}
	return os.Rename(tmp, d.path)
}
