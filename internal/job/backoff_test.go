package job

import (
	"testing"
	"time"
)

func TestBackoffGrowsAndCaps(t *testing.T) {
	b := Backoff{Base: time.Second, Max: 30 * time.Second, Rand: func() float64 { return 0.999999 }}
	want := []time.Duration{1, 2, 4, 8, 16, 30, 30}
	for i, w := range want {
		got := b.Delay(int32(i + 1))
		w *= time.Second
		if got > w || got < w-time.Millisecond*10 {
			t.Errorf("attempt %d: got %v, want about %v", i+1, got, w)
		}
	}
}

func TestBackoffJitterBounds(t *testing.T) {
	lo := Backoff{Base: 10 * time.Second, Max: time.Hour, Rand: func() float64 { return 0 }}
	if got := lo.Delay(1); got != 5*time.Second {
		t.Errorf("min jitter: got %v", got)
	}
	for i := 0; i < 1000; i++ {
		d := Backoff{Base: 10 * time.Second, Max: time.Hour}.Delay(3)
		if d < 20*time.Second || d > 40*time.Second {
			t.Fatalf("delay %v outside [20s,40s]", d)
		}
	}
}

func TestBackoffHugeAttemptDoesNotOverflow(t *testing.T) {
	d := Backoff{Base: time.Second, Max: time.Hour}.Delay(500)
	if d <= 0 || d > time.Hour {
		t.Fatalf("got %v", d)
	}
}
