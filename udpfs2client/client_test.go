package udpfs2client

import (
	"testing"
	"time"
)

// The unanswered-resume epoch starts at adopted + 1 and never exceeds
// adopted + resumeMaxAdvance (wire spec: at most + 8).
func TestResumeEpochCap(t *testing.T) {
	for _, adopted := range []uint8{0, 100, 250, 255} {
		if got := resumeEpoch(adopted, 0); got != adopted+1 {
			t.Fatalf("adopted %d, t=0: epoch %d, want %d", adopted, got, adopted+1)
		}
		if got := resumeEpoch(adopted, resumeStep+time.Millisecond); got != adopted+2 {
			t.Fatalf("adopted %d, one step: epoch %d", adopted, got)
		}
		for d := time.Duration(0); d < 10*time.Minute; d += 250 * time.Millisecond {
			if adv := resumeEpoch(adopted, d) - adopted; adv < 1 || adv > resumeMaxAdvance {
				t.Fatalf("adopted %d after %v: advance %d (want 1..%d)", adopted, d, adv, resumeMaxAdvance)
			}
		}
		if adv := resumeEpoch(adopted, time.Hour) - adopted; adv != resumeMaxAdvance {
			t.Fatalf("cap: advance %d, want %d", adv, resumeMaxAdvance)
		}
	}
}
