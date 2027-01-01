package ingest

import (
	"fmt"
	"net/http"
)

func (s *Server) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		stats := s.Stats()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = fmt.Fprintf(w,
			"# TYPE gonet_events_received_total counter\ngonet_events_received_total %d\n"+
				"# TYPE gonet_events_enqueued_total counter\ngonet_events_enqueued_total %d\n"+
				"# TYPE gonet_events_dropped_total counter\ngonet_events_dropped_total %d\n"+
				"# TYPE gonet_events_processed_total counter\ngonet_events_processed_total %d\n"+
				"# TYPE gonet_tcp_connections_active gauge\ngonet_tcp_connections_active %d\n"+
				"# TYPE gonet_tcp_connections_rejected_total counter\ngonet_tcp_connections_rejected_total %d\n"+
				"# TYPE gonet_tcp_framing_errors_total counter\ngonet_tcp_framing_errors_total %d\n",
			stats.Received, stats.Enqueued, stats.Dropped, stats.Processed,
			stats.ActiveTCPConnections, stats.RejectedConnections, stats.TCPFramingErrors,
		)
	})
}
