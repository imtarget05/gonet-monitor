package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gonet-monitor/internal/ingest"
	"gonet-monitor/internal/journal"
	"gonet-monitor/internal/monitor"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	tcpAddress := flag.String("tcp", "0.0.0.0:9000", "TCP event listener address")
	udpAddress := flag.String("udp", "0.0.0.0:9001", "UDP event listener address")
	window := flag.Duration("window", 10*time.Second, "rolling alert window")
	threshold := flag.Int("threshold", 100, "events required to trigger an alert in the window")
	history := flag.String("history", "", "optional append-only JSONL journal (private file, fsync per record)")
	metricsAddress := flag.String("metrics", "127.0.0.1:9100", "local Prometheus metrics address; empty disables")
	flag.Parse()

	engine, err := monitor.NewEngine(*window, *threshold)
	if err != nil {
		return err
	}

	replayEvents, err := journal.ReadEvents(*history, time.Now().Add(-*window))
	if err != nil {
		return err
	}
	for _, event := range replayEvents {
		engine.Record(event)
	}

	writer, err := journal.Open(*history, os.Stdout)
	if err != nil {
		return err
	}
	defer writer.Close()

	events := make(chan monitor.Event, 1024)
	server, err := ingest.Listen(*tcpAddress, *udpAddress, events)
	if err != nil {
		return fmt.Errorf("start network listeners: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var metricsServer *http.Server
	var metricsErrors chan error
	if *metricsAddress != "" {
		metricsListener, err := net.Listen("tcp", *metricsAddress)
		if err != nil {
			return fmt.Errorf("start metrics listener: %w", err)
		}
		metricsMux := http.NewServeMux()
		metricsMux.Handle("GET /metrics", server.MetricsHandler())
		metricsMux.HandleFunc("GET /healthz", healthHandler)
		metricsServer = &http.Server{
			Handler:           metricsMux,
			ReadHeaderTimeout: time.Second,
		}
		metricsErrors = make(chan error, 1)
		go func() {
			if err := metricsServer.Serve(metricsListener); err != nil && err != http.ErrServerClosed {
				metricsErrors <- err
			}
		}()
		defer metricsServer.Shutdown(context.Background())
	}

	runDone := make(chan error, 1)
	go func() {
		runDone <- server.Run(ctx)
	}()

	// Wait for listener shutdown even if the journal fails.
	joined := false
	defer func() {
		stop()
		if !joined {
			<-runDone
		}
	}()
	processEvent := func(event monitor.Event) error {
		if err := writer.Write(struct {
			Type  string        `json:"type"`
			Event monitor.Event `json:"event"`
		}{Type: "event", Event: event}); err != nil {
			return fmt.Errorf("write event log: %w", err)
		}
		if alert, ok := engine.Record(event); ok {
			if err := writer.Write(struct {
				Type  string        `json:"type"`
				Alert monitor.Alert `json:"alert"`
			}{Type: "alert", Alert: alert}); err != nil {
				return fmt.Errorf("write alert log: %w", err)
			}
		}

		server.MarkProcessed()
		return nil
	}
	drainEvents := func() error {
		for {
			select {
			case event := <-events:
				if err := processEvent(event); err != nil {
					return err
				}
			default:
				return nil
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			err := <-runDone
			joined = true
			if drainErr := drainEvents(); drainErr != nil {
				return drainErr
			}
			return err
		case err := <-runDone:
			joined = true
			if drainErr := drainEvents(); drainErr != nil {
				return drainErr
			}
			if err != nil {
				return fmt.Errorf("network listener stopped: %w", err)
			}
			return nil
		case err := <-metricsErrors:
			return fmt.Errorf("metrics listener stopped: %w", err)
		case event := <-events:
			if err := processEvent(event); err != nil {
				return err
			}
		}

	}
}

func healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintln(w, `{"status":"ok"}`)
}
