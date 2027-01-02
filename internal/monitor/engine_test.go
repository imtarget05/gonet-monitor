package monitor

import (
	"sync"
	"testing"
	"time"
)

func TestEngineEmitsAlertWhenWindowThresholdIsReached(t *testing.T) {
	window := time.Minute
	engine := newEngine(t, window, 3)
	now := time.Date(2026, time.December, 17, 0, 0, 0, 0, time.UTC)

	for i := 0; i < 2; i++ {
		if alert, ok := engine.Record(Event{At: now.Add(time.Duration(i) * time.Second)}); ok {
			t.Fatalf("unexpected alert before threshold: %+v", alert)
		}
	}

	alert, ok := engine.Record(Event{At: now.Add(2 * time.Second)})
	if !ok {
		t.Fatal("expected alert when event threshold is reached")
	}
	if alert.Count != 3 || alert.Threshold != 3 {
		t.Fatalf("unexpected alert: %+v", alert)
	}
}

func TestEngineDoesNotRepeatAlertUntilCountFallsBelowThreshold(t *testing.T) {
	engine := newEngine(t, time.Minute, 2)
	now := time.Date(2026, time.December, 17, 0, 0, 0, 0, time.UTC)

	engine.Record(Event{At: now})
	if _, ok := engine.Record(Event{At: now.Add(time.Second)}); !ok {
		t.Fatal("expected first alert")
	}
	if alert, ok := engine.Record(Event{At: now.Add(2 * time.Second)}); ok {
		t.Fatalf("unexpected repeated alert: %+v", alert)
	}

	if _, ok := engine.Record(Event{At: now.Add(2 * time.Minute)}); ok {
		t.Fatal("unexpected alert after the window expired")
	}
	if _, ok := engine.Record(Event{At: now.Add(2*time.Minute + time.Second)}); !ok {
		t.Fatal("expected alert after the count crossed the threshold again")
	}
}

func TestEngineIgnoresEventsOutsideTheRollingWindow(t *testing.T) {
	engine := newEngine(t, time.Minute, 2)
	now := time.Date(2026, time.December, 17, 0, 0, 0, 0, time.UTC)

	engine.Record(Event{At: now})
	if alert, ok := engine.Record(Event{At: now.Add(time.Minute)}); ok {
		t.Fatalf("event at the window boundary should expire the older event: %+v", alert)
	}
}

func TestEngineMaintainsRollingWindowForOutOfOrderEvents(t *testing.T) {
	engine := newEngine(t, time.Minute, 3)
	now := time.Date(2026, time.December, 17, 0, 0, 0, 0, time.UTC)

	for _, offset := range []time.Duration{30 * time.Second, 0, 70 * time.Second} {
		if alert, ok := engine.Record(Event{At: now.Add(offset)}); ok {
			t.Fatalf("unexpected alert after event at +%s: %+v", offset, alert)
		}
	}

	alert, ok := engine.Record(Event{At: now.Add(71 * time.Second)})
	if !ok {
		t.Fatal("expected alert when three in-window events are present")
	}
	if alert.Count != 3 {
		t.Fatalf("alert count=%d, want 3", alert.Count)
	}
}

func TestEngineCanAlertAgainAfterWindowExpiresAtThresholdOne(t *testing.T) {
	engine := newEngine(t, time.Minute, 1)
	now := time.Date(2026, time.December, 17, 0, 0, 0, 0, time.UTC)

	if _, ok := engine.Record(Event{At: now}); !ok {
		t.Fatal("expected alert for the first event")
	}
	if _, ok := engine.Record(Event{At: now.Add(time.Minute + time.Second)}); !ok {
		t.Fatal("expected another alert after the first window expired")
	}
}

func TestEngineRecordsConcurrentEventsSafely(t *testing.T) {
	const eventCount = 100
	engine := newEngine(t, time.Minute, eventCount)
	now := time.Date(2026, time.December, 17, 0, 0, 0, 0, time.UTC)

	var workers sync.WaitGroup
	alerts := make(chan Alert, eventCount)
	for range eventCount {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if alert, ok := engine.Record(Event{At: now}); ok {
				alerts <- alert
			}
		}()
	}
	workers.Wait()
	close(alerts)

	alertCount := 0
	for alert := range alerts {
		alertCount++
		if alert.Count != eventCount {
			t.Errorf("alert count = %d, want %d", alert.Count, eventCount)
		}
	}
	if alertCount != 1 {
		t.Fatalf("alert count = %d, want 1", alertCount)
	}
}

func newEngine(t *testing.T, window time.Duration, threshold int) *Engine {
	t.Helper()

	engine, err := NewEngine(window, threshold)
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}
	return engine
}
