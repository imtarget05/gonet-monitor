package monitor

import (
	"errors"
	"sort"
	"sync"
	"time"
)

type Event struct {
	Protocol   string    `json:"protocol"`
	RemoteAddr string    `json:"remote_addr"`
	Bytes      int       `json:"bytes"`
	At         time.Time `json:"at"`
}

type Alert struct {
	Count     int           `json:"count"`
	Threshold int           `json:"threshold"`
	Window    time.Duration `json:"window"`
	Triggered time.Time     `json:"triggered_at"`
}

type Engine struct {
	mu        sync.Mutex
	window    time.Duration
	threshold int
	events    []time.Time
	head      int
	latest    time.Time // event-time watermark used to prune late arrivals
	hasLatest bool
	alerted   bool
}

func NewEngine(window time.Duration, threshold int) (*Engine, error) {
	if window <= 0 {
		return nil, errors.New("window must be greater than zero")
	}
	if threshold <= 0 {
		return nil, errors.New("threshold must be greater than zero")
	}

	return &Engine{
		window:    window,
		threshold: threshold,
	}, nil
}

func (e *Engine) Record(event Event) (Alert, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if !e.hasLatest || event.At.After(e.latest) {
		e.latest = event.At
		e.hasLatest = true
	}
	cutoff := e.latest.Add(-e.window)
	for e.head < len(e.events) && !e.events[e.head].After(cutoff) {
		e.head++
	}
	if e.head == len(e.events) {
		e.events = e.events[:0]
		e.head = 0
		e.alerted = false
	} else if e.head >= 1024 && e.head*2 >= len(e.events) {
		e.events = append(e.events[:0], e.events[e.head:]...)
		e.head = 0
	}

	if event.At.After(cutoff) {
		active := len(e.events) - e.head
		if active == 0 || !event.At.Before(e.events[len(e.events)-1]) {
			e.events = append(e.events, event.At)
		} else {
			insertAt := e.head + sort.Search(active, func(i int) bool {
				return e.events[e.head+i].After(event.At)
			})
			e.events = append(e.events, time.Time{})
			copy(e.events[insertAt+1:], e.events[insertAt:])
			e.events[insertAt] = event.At
		}
	}

	count := len(e.events) - e.head
	if count < e.threshold {
		e.alerted = false
		return Alert{}, false
	}
	if e.alerted {
		return Alert{}, false
	}

	e.alerted = true
	return Alert{
		Count:     count,
		Threshold: e.threshold,
		Window:    e.window,
		Triggered: event.At,
	}, true
}
