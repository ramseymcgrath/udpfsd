package udprdma2

import (
	"context"
	"sync"
	"testing"
	"time"
)

// With MaxBurst set, new DATA never leaves more than MaxBurst packets back
// to back: neither the flight before the first RTT sample (unpaced without
// the cap) nor later, when the CC's pacing rate would allow a larger bucket.
func TestMaxBurstCapsBackToBackData(t *testing.T) {
	for _, tc := range []struct {
		name string
		cc   CongestionControl
	}{
		{"no RTT sample yet", pacedCC{w: 1024}},
		{"fast pacing rate", pacedCC{w: 1024, rate: 50000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var times []time.Time
			s := NewSession(Config{CC: tc.cc, MaxBurst: 8}, func(b []byte) error {
				if b[0]&0xF == TypeData {
					mu.Lock()
					times = append(times, time.Now())
					mu.Unlock()
				}
				return nil
			})
			defer s.Close()
			go s.SendMessage(context.Background(), 1, nil, make([]byte, 200*defaultMaxPayload))
			time.Sleep(300 * time.Millisecond)
			mu.Lock()
			defer mu.Unlock()
			if len(times) < 16 {
				t.Fatalf("only %d DATA packets sent", len(times))
			}
			// Packets within 100 us of the previous one count as one burst
			// (the pacer never sleeps less than paceMinSleep = 200 us).
			run, worst := 1, 1
			for i := 1; i < len(times); i++ {
				if times[i].Sub(times[i-1]) < 100*time.Microsecond {
					run++
				} else {
					run = 1
				}
				if run > worst {
					worst = run
				}
			}
			if worst > 8 {
				t.Fatalf("longest back-to-back run = %d packets, want <= 8", worst)
			}
		})
	}
}
