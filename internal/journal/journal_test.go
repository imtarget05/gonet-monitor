package journal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReadEventsRestartsWithinWindow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	var output bytes.Buffer
	w, err := Open(path, &output)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	records := []map[string]any{
		{"type": "event", "event": map[string]any{"protocol": "tcp", "remote_addr": "127.0.0.1:1", "bytes": 1, "at": now.Add(-2 * time.Minute)}},
		{"type": "event", "event": map[string]any{"protocol": "udp", "remote_addr": "127.0.0.1:2", "bytes": 2, "at": now.Add(-10 * time.Second)}},
		{"type": "alert", "alert": map[string]any{"count": 1}},
	}
	for _, record := range records {
		if err := w.Write(record); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	events, err := ReadEvents(path, now.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Bytes != 2 {
		t.Fatalf("replay window mismatch: %+v", events)
	}
}

func TestReadEventsIgnoresInterruptedFinalRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	complete := "{\"type\":\"event\",\"event\":{\"protocol\":\"tcp\",\"remote_addr\":\"127.0.0.1:1\",\"bytes\":1,\"at\":\"2027-01-01T00:00:00Z\"}}\n"
	if err := os.WriteFile(path, []byte(complete+"{\"type\":\"event\""), 0600); err != nil {
		t.Fatal(err)
	}

	events, err := ReadEvents(path, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("expected complete record only: %+v", events)
	}
}

func TestOpenRepairsInterruptedFinalRecordBeforeAppending(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	complete := "{\"type\":\"event\",\"event\":{\"protocol\":\"tcp\",\"remote_addr\":\"127.0.0.1:1\",\"bytes\":1,\"at\":\"2027-01-01T00:00:02Z\"}}\n"
	if err := os.WriteFile(path, []byte(complete+"{\"type\":\"event\",\"event\":"), 0600); err != nil {
		t.Fatal(err)
	}

	var output bytes.Buffer
	w, err := Open(path, &output)
	if err != nil {
		t.Fatal(err)
	}
	next := map[string]any{
		"type":  "event",
		"event": map[string]any{"protocol": "udp", "remote_addr": "127.0.0.1:2", "bytes": 2, "at": "2027-01-01T00:00:01Z"},
	}
	if err := w.Write(next); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	events, err := ReadEvents(path, time.Time{})
	if err != nil {
		t.Fatalf("replay after restart append: %v", err)
	}
	if len(events) != 2 || events[0].Bytes != 1 || events[1].Bytes != 2 {
		t.Fatalf("recovered events=%+v, want complete records in append order", events)
	}
}

func TestAppendAcrossRestartAndStdout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	var output bytes.Buffer
	for _, kind := range []string{"event", "alert"} {
		w, err := Open(path, &output)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Write(map[string]string{"type": kind}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := "{\"type\":\"event\"}\n{\"type\":\"alert\"}\n"
	if string(data) != want || output.String() != want {
		t.Fatalf("journal=%q output=%q", data, output.String())
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("mode=%o", info.Mode().Perm())
	}
}

func TestDisabledJournal(t *testing.T) {
	var output bytes.Buffer
	w, err := Open("", &output)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write("event"); err != nil {
		t.Fatal(err)
	}
	if output.String() != "\"event\"\n" {
		t.Fatal(output.String())
	}
}
func TestRejectUnsafePermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	if err := os.WriteFile(path, nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if w, err := Open(path, &bytes.Buffer{}); err == nil {
		w.Close()
		t.Fatal("accepted unsafe file")
	}
}
func TestClosedFileFailsBeforeOutput(t *testing.T) {
	var output bytes.Buffer
	w, err := Open(filepath.Join(t.TempDir(), "events.jsonl"), &output)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Write("event"); err == nil || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("err=%v", err)
	}
	if output.Len() != 0 {
		t.Fatal("output was written after failed append")
	}
}

func TestRejectSymlink(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	if err := os.Symlink(path+"-target", path); err != nil {
		t.Fatal(err)
	}
	if w, err := Open(path, &bytes.Buffer{}); err == nil {
		w.Close()
		t.Fatal("accepted symlink")
	}
}
