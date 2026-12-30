package controller

import (
	"net/http"
	"sync/atomic"
	"time"
)

// clockLimit is how far the clock of the operator may be off from the clock of the API server.
const clockLimit = 5 * time.Minute

// Clock is the time of the operator. It takes the wall clock once and goes on evenly from there, so a clock that
// somebody sets, or that jumps, ends no pause and no period of the planner early. The first time itself can be wrong,
// so the clock compares itself with the answers of the API server.
type Clock struct {
	now func() time.Time
	off atomic.Int64
}

// NewClock starts a clock.
func NewClock() *Clock {
	start := time.Now()
	return ClockOf(func() time.Time { return start.Round(0).Add(time.Since(start)) })
}

// ClockOf is a clock with another source, for tests.
func ClockOf(now func() time.Time) *Clock { return &Clock{now: now} }

// Now is the present time in whole seconds, as Kubernetes stores it.
func (c *Clock) Now() time.Time { return c.now().UTC().Truncate(time.Second) }

// Off is how far the clock is ahead of the API server, or zero while the difference does not matter.
func (c *Clock) Off() time.Duration {
	off := time.Duration(c.off.Load())
	if off.Abs() <= clockLimit {
		return 0
	}
	return off.Round(time.Minute)
}

// Watch reads the date of each answer of the API server.
func (c *Clock) Watch(next http.RoundTripper) http.RoundTripper {
	return roundTripper(func(r *http.Request) (*http.Response, error) {
		answer, err := next.RoundTrip(r)
		if err == nil {
			if date, err := http.ParseTime(answer.Header.Get("Date")); err == nil {
				c.off.Store(int64(c.Now().Sub(date)))
			}
		}
		return answer, err
	})
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
