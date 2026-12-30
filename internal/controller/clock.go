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
// so the clock compares itself with the answers of the API server. If it is wrong and the wall clock is right by then,
// it begins again from the wall clock. Nothing was done with the wrong time, because the operator stands still then.
type Clock struct {
	now  atomic.Pointer[func() time.Time]
	wall func() time.Time // nil if there is only one source
	off  atomic.Int64
	// corrected counts the new beginnings.
	corrected atomic.Int64
}

// NewClock starts a clock.
func NewClock() *Clock {
	c := ClockOf(evenly(time.Now()))
	c.wall = time.Now
	return c
}

// ClockOf is a clock with another source, for tests.
func ClockOf(now func() time.Time) *Clock {
	c := &Clock{}
	c.now.Store(&now)
	return c
}

func evenly(start time.Time) func() time.Time {
	begin := time.Now()
	return func() time.Time { return start.Round(0).Add(time.Since(begin)) }
}

// Now is the present time in whole seconds, as Kubernetes stores it.
func (c *Clock) Now() time.Time { return (*c.now.Load())().UTC().Truncate(time.Second) }

// compare notes the time of the API server.
func (c *Clock) compare(date time.Time) {
	if c.wall != nil && c.Now().Sub(date).Abs() > clockLimit {
		if wall := c.wall(); wall.Sub(date).Abs() <= clockLimit {
			now := evenly(wall)
			c.now.Store(&now)
			c.corrected.Add(1)
		}
	}
	c.off.Store(int64(c.Now().Sub(date)))
}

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
				c.compare(date)
			}
		}
		return answer, err
	})
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
