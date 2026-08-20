package stats_test

import (
	"sync"
	"testing"

	"github.com/convin/webhook-ingest/internal/stats"
)

func TestCacheRecordAccumulates(t *testing.T) {
	c := stats.NewCache()

	c.Record("acc_1", 30)
	c.Record("acc_1", 12)
	c.Record("acc_2", 5)

	got := c.Get("acc_1")
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("acc_1: got %+v, want CallCount=2 TotalDurationSec=42", got)
	}

	other := c.Get("acc_2")
	if other.CallCount != 1 || other.TotalDurationSec != 5 {
		t.Fatalf("acc_2: got %+v, want CallCount=1 TotalDurationSec=5", other)
	}
}

func TestCacheGetUnknownAccountIsZero(t *testing.T) {
	c := stats.NewCache()
	if got := c.Get("nobody"); got.CallCount != 0 || got.TotalDurationSec != 0 {
		t.Fatalf("got %+v, want zero value", got)
	}
}

// TestCacheRecordIsSafeForConcurrentUse guards against the bug where Record
// mutated the map without holding c.mu at all (Get took a read lock, but
// Record took no lock). Under `go test -race`, concurrent calls to Record
// trigger the race detector before the fix; after adding the missing
// c.mu.Lock()/Unlock(), it's clean. This can silently corrupt or lose
// increments even when every event_id is unique, which is a second,
// independent contributor to the stats-drift symptom beyond the DB-level
// dedup race.
func TestCacheRecordIsSafeForConcurrentUse(t *testing.T) {
	c := stats.NewCache()

	const concurrency = 50
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			c.Record("acc_shared", 1)
		}()
	}
	wg.Wait()

	got := c.Get("acc_shared")
	if got.CallCount != concurrency {
		t.Fatalf("CallCount = %d after %d concurrent Record calls, want %d (lost update under the race)",
			got.CallCount, concurrency, concurrency)
	}
}
