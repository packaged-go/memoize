package memoize_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/packaged-go/memoize"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

var errBackend = errors.New("backend down")

// failingAfterFirst returns a source that succeeds with 1 on its first call.
// After that it returns errBackend while fail is set, otherwise the call
// number.
func failingAfterFirst() (*int32, *atomic.Bool, memoize.KeySourceFunc[string, int]) {
	calls := new(int32)
	fail := new(atomic.Bool)
	fail.Store(true)
	return calls, fail, func(ctx context.Context, key string) (int, error) {
		n := atomic.AddInt32(calls, 1)
		if n > 1 && fail.Load() {
			return 0, errBackend
		}
		return int(n), nil
	}
}

func mustGet(t *testing.T, m *memoize.Memoizer[string, int, memoize.Params], want int) {
	t.Helper()
	v, err := m.Get("k")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if v != want {
		t.Fatalf("expected %d, got %d", want, v)
	}
}

func TestDefaultRefreshErrorReplacesValue(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(time.Second),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	if _, err := m.Get("k"); !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error without WithStaleOnError, got %v", err)
	}
}

func TestStaleOnErrorServesStaleAndBacksOff(t *testing.T) {
	calls, fail, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithMaximumErrorTTL(200*time.Millisecond),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	// The refresh fails: the caller waiting on it gets the stale value.
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(calls); got != 2 {
		t.Fatalf("expected one failed refresh, got %d calls", got)
	}

	// The error is cached, so the source is left alone until it expires.
	for i := 0; i < 5; i++ {
		mustGet(t, m, 1)
	}
	if got := atomic.LoadInt32(calls); got != 2 {
		t.Fatalf("expected the cached error to back off the source, got %d calls", got)
	}

	// After the error TTL the next Get retries. It fails again: still stale.
	time.Sleep(250 * time.Millisecond)
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(calls); got != 3 {
		t.Fatalf("expected a retry after the error TTL, got %d calls", got)
	}

	// The backend recovers: the next retry returns the fresh value.
	fail.Store(false)
	time.Sleep(250 * time.Millisecond)
	mustGet(t, m, 4)
}

func TestStaleOnErrorStopsAtMaximumTTL(t *testing.T) {
	calls, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(60*time.Millisecond),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithMaximumErrorTTL(15*time.Millisecond),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	start := time.Now()
	mustGet(t, m, 1)

	// Every refresh fails: the stale value is served until maxTTL, then errors.
	served := 0
	for {
		time.Sleep(4 * time.Millisecond)
		v, err := m.Get("k")
		elapsed := time.Since(start)
		if err != nil {
			if !errors.Is(err, errBackend) {
				t.Fatalf("expected backend error, got %v", err)
			}
			if elapsed < 60*time.Millisecond {
				t.Fatalf("error returned at %v, before maxTTL", elapsed)
			}
			break
		}
		if v != 1 {
			t.Fatalf("expected 1, got %d", v)
		}
		served++
		if elapsed > 500*time.Millisecond {
			t.Fatalf("still served at %v, well past maxTTL", elapsed)
		}
	}
	if served == 0 {
		t.Fatal("expected the stale value to be served before maxTTL")
	}

	// Backed off: far fewer source calls than Gets (~15 Gets before maxTTL).
	if got := atomic.LoadInt32(calls); got > 7 {
		t.Fatalf("expected about one retry per error TTL, got %d calls", got)
	}
}

func TestStaleOnErrorWithGetFresh(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	v, err := m.GetFresh("k")
	if err != nil || v != 1 {
		t.Fatalf("expected stale 1 from GetFresh, got %d, %v", v, err)
	}
}

func TestStaleOnErrorAfterSlowRefreshFails(t *testing.T) {
	var calls int32
	release := make(chan struct{})
	core, logs := observer.New(zap.DebugLevel)
	m := memoize.NewKeyed[string, int](
		func(ctx context.Context, key string) (int, error) {
			if atomic.AddInt32(&calls, 1) == 1 {
				return 1, nil
			}
			<-release
			return 0, errBackend
		},
		memoize.WithDebugging(zap.New(core)),
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(5*time.Millisecond),
		memoize.WithMaximumErrorTTL(time.Hour),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	// Slow refresh: stale value after maxResponseTime, as without the option.
	mustGet(t, m, 1)

	// Once the background refresh fails and its error is cached, the cached
	// error serves the stale value.
	close(release)
	waitForCachedError(t, logs)
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("expected one refresh, got %d calls", got)
	}
}

func TestStaleOnErrorCleanupKeepsStaleValue(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithMaximumErrorTTL(10*time.Millisecond),
		memoize.WithCleanupInterval(0),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)
	mustGet(t, m, 1)

	// The cached error has expired, but the stale value it kept has not.
	time.Sleep(15 * time.Millisecond)
	if removed := m.Cleanup(); removed != 0 {
		t.Fatalf("expected cleanup to keep the stale value, removed %d", removed)
	}
	mustGet(t, m, 1)
}

func TestStaleOnErrorColdMissReturnsError(t *testing.T) {
	m := memoize.NewKeyed[string, int](
		func(ctx context.Context, key string) (int, error) {
			return 0, errBackend
		},
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	if _, err := m.Get("k"); !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error on cold miss, got %v", err)
	}
}

func TestStaleOnErrorAfterDeleteReturnsError(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)
	mustGet(t, m, 1)

	m.Delete("k")
	if _, err := m.Get("k"); !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error after Delete, got %v", err)
	}
}

// waitForCachedError waits until a source call that failed has been cached.
func waitForCachedError(t *testing.T, logs *observer.ObservedLogs) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		for _, e := range logs.FilterMessage("memoize.source.result").All() {
			fields := e.ContextMap()
			if fields["cached"] == true && fields["error"] != nil {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("timed out waiting for the failed refresh to be cached")
}

func TestStaleOnErrorExpiredStaleNotReturnedWithError(t *testing.T) {
	calls, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(50*time.Millisecond),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithMaximumErrorTTL(time.Hour),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)
	mustGet(t, m, 1) // refresh fails: error cached for an hour, stale until 50ms

	// Past maxTTL, the cached error is still live. It must come back with the
	// zero value, not the expired stale value.
	time.Sleep(60 * time.Millisecond)
	v, err := m.Get("k")
	if !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error past maxTTL, got %v", err)
	}
	if v != 0 {
		t.Fatalf("expected the zero value with the error, got %d", v)
	}
	if got := atomic.LoadInt32(calls); got != 2 {
		t.Fatalf("expected the cached error to avoid a retry, got %d calls", got)
	}
}

func TestStaleOnErrorExtendExtendsStaleValue(t *testing.T) {
	calls, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(100*time.Millisecond),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithMaximumErrorTTL(200*time.Millisecond),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)
	mustGet(t, m, 1) // refresh fails at ~10ms: error until ~210ms, stale until 100ms

	if err := m.Extend("k", time.Hour); err != nil {
		t.Fatalf("extend: %v", err)
	}

	// Past the original maxTTL: the stale value is still served, and the cached
	// error still holds off retries.
	time.Sleep(120 * time.Millisecond)
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(calls); got != 2 {
		t.Fatalf("expected no retry while the error is cached, got %d calls", got)
	}

	// The error expires at its usual time, so retries resume. Still stale.
	time.Sleep(100 * time.Millisecond)
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(calls); got != 3 {
		t.Fatalf("expected a retry once the error expired, got %d calls", got)
	}
}
