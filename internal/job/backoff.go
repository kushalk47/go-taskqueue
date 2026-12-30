package job

import (
	"math/rand/v2"
	"time"
)

// Backoff computes retry delays: exponential growth capped at Max, with
// "equal jitter" so the result lies in [d/2, d]. Jitter keeps a burst of
// failures from retrying in lockstep.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
	// Rand returns a value in [0,1). Nil uses math/rand/v2.
	Rand func() float64
}

// Delay returns the wait before retrying after the given failed attempt (1-based).
func (b Backoff) Delay(attempt int32) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := b.Base
	for i := int32(1); i < attempt; i++ {
		if d >= b.Max/2 {
			d = b.Max
			break
		}
		d *= 2
	}
	if d > b.Max {
		d = b.Max
	}
	r := rand.Float64
	if b.Rand != nil {
		r = b.Rand
	}
	half := d / 2
	return half + time.Duration(r()*float64(d-half))
}
