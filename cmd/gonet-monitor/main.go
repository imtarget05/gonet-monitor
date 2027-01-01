package main

import (
	"context"
	"flag"
	"fmt"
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
	flag.Parse()

	engine, err := monitor.NewEngine(*window, *threshold)
	if err != nil {
		return err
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
	for {
		select {
		case <-ctx.Done():
			err := <-runDone
			joined = true
			return err
		case err := <-runDone:
			joined = true
			if err != nil {
				return fmt.Errorf("network listener stopped: %w", err)
			}
			return nil
		case event := <-events:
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
		}
	}
}
