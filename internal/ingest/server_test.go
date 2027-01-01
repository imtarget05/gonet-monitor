package ingest

import (
	"context"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gonet-monitor/internal/monitor"
)

func TestQueueDropsNewestEventWhenFull(t *testing.T) {
	events := make(chan monitor.Event, 1)
	server := &Server{events: events}
	event := monitor.Event{Protocol: "udp", Bytes: 1, At: time.Now()}

	server.enqueue(context.Background(), event)
	server.enqueue(context.Background(), event)

	stats := server.Stats()
	if stats.Received != 2 || stats.Enqueued != 1 || stats.Dropped != 1 {
		t.Fatalf("unexpected queue stats: %+v", stats)
	}
	if len(events) != 1 {
		t.Fatalf("queued events = %d, want 1", len(events))
	}
}

func TestMetricsExposeEventLossAndProcessingCounts(t *testing.T) {
	server := &Server{events: make(chan monitor.Event, 1)}
	server.received.Store(3)
	server.enqueued.Store(2)
	server.dropped.Store(1)
	server.processed.Store(2)
	server.rejected.Store(4)

	response := httptest.NewRecorder()
	server.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))

	for _, metric := range []string{
		"gonet_events_received_total 3",
		"gonet_events_enqueued_total 2",
		"gonet_events_dropped_total 1",
		"gonet_events_processed_total 2",
		"gonet_tcp_connections_rejected_total 4",
	} {
		if !strings.Contains(response.Body.String(), metric) {
			t.Errorf("metrics response missing %q: %s", metric, response.Body.String())
		}
	}
}

func TestServerIngestsTCPAndUDPEvents(t *testing.T) {
	events := make(chan monitor.Event, 8)
	server, err := Listen("127.0.0.1:0", "127.0.0.1:0", events)
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var runErr error
	go func() {
		runErr = server.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("server did not stop after context cancellation")
		}
	})

	tcpConn, err := net.DialTimeout("tcp", server.TCPAddr(), time.Second)
	if err != nil {
		t.Fatalf("dial TCP listener: %v", err)
	}
	if _, err := tcpConn.Write([]byte("hello")); err != nil {
		tcpConn.Close()
		t.Fatalf("write TCP event: %v", err)
	}
	if err := tcpConn.Close(); err != nil {
		t.Fatalf("close TCP connection: %v", err)
	}

	udpConn, err := net.DialTimeout("udp", server.UDPAddr(), time.Second)
	if err != nil {
		t.Fatalf("dial UDP listener: %v", err)
	}
	if _, err := udpConn.Write([]byte("world!")); err != nil {
		udpConn.Close()
		t.Fatalf("write UDP event: %v", err)
	}
	if err := udpConn.Close(); err != nil {
		t.Fatalf("close UDP connection: %v", err)
	}

	seen := map[string]int{}
	for len(seen) < 2 {
		select {
		case event := <-events:
			seen[event.Protocol] = event.Bytes
			if event.RemoteAddr == "" || event.At.IsZero() {
				t.Fatalf("event missing connection metadata: %+v", event)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for TCP and UDP events; received: %+v", seen)
		}
	}
	if seen["tcp"] != len("hello") {
		t.Errorf("TCP event bytes = %d, want %d", seen["tcp"], len("hello"))
	}
	if seen["udp"] != len("world!") {
		t.Errorf("UDP event bytes = %d, want %d", seen["udp"], len("world!"))
	}

	cancel()
	select {
	case <-done:
		if runErr != nil {
			t.Fatalf("Run() error after cancellation = %v", runErr)
		}
	case <-time.After(time.Second):
		t.Fatal("server did not stop after context cancellation")
	}
}
