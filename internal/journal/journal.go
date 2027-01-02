// Package journal provides an optional append-only JSON Lines audit log.
package journal

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"gonet-monitor/internal/monitor"
)

// Writer persists records before mirroring them to the requested output.
type Writer struct {
	file   *os.File
	output io.Writer
}

// ReadEvents loads complete event records whose timestamps are not older than
// since. A final unterminated line is ignored as a possible interrupted append.
func ReadEvents(path string, since time.Time) ([]monitor.Event, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("open journal for replay: %w", err)
	}

	var events []monitor.Event
	lines := strings.Split(string(data), "\n")
	if len(lines) > 0 && lines[len(lines)-1] != "" {
		lines = lines[:len(lines)-1]
	}
	for _, rawLine := range lines {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		var record struct {
			Type  string        `json:"type"`
			Event monitor.Event `json:"event"`
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			return nil, fmt.Errorf("decode journal record: %w", err)
		}
		if record.Type == "event" && !record.Event.At.Before(since) {
			events = append(events, record.Event)
		}
	}
	return events, nil
}

// Open opens an audit file in append mode. An empty path disables persistence.
func Open(path string, output io.Writer) (*Writer, error) {
	if output == nil {
		return nil, fmt.Errorf("output must not be nil")
	}
	w := &Writer{output: output}
	if path == "" {
		return w, nil
	}
	// Check before opening to avoid blocking on a preexisting named pipe.
	// The directory must remain trusted while the service runs.
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("journal path must be a regular file")
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("stat journal: %w", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return nil, fmt.Errorf("open journal: %w", err)
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("journal path must be a regular file")
	}
	// Reject files with broader permissions: network metadata can be sensitive.
	if info.Mode().Perm()&0077 != 0 {
		f.Close()
		return nil, fmt.Errorf("journal is accessible by other users; require mode 0600 or stricter")
	}
	if err := repairInterruptedTail(f); err != nil {
		f.Close()
		return nil, fmt.Errorf("repair interrupted journal tail: %w", err)
	}
	w.file = f
	return w, nil
}

// repairInterruptedTail removes an unterminated final record before append.
func repairInterruptedTail(f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	if size == 0 {
		return nil
	}

	var lastByte [1]byte
	if _, err := f.Seek(size-1, io.SeekStart); err != nil {
		return err
	}
	if _, err := io.ReadFull(f, lastByte[:]); err != nil {
		return err
	}
	if lastByte[0] == '\n' {
		_, err := f.Seek(0, io.SeekEnd)
		return err
	}

	const chunkSize = 4096
	buffer := make([]byte, chunkSize)
	for end := size; end > 0; {
		start := end - chunkSize
		if start < 0 {
			start = 0
		}
		length := int(end - start)
		if _, err := f.Seek(start, io.SeekStart); err != nil {
			return err
		}
		if _, err := io.ReadFull(f, buffer[:length]); err != nil {
			return err
		}
		if newline := bytes.LastIndexByte(buffer[:length], '\n'); newline >= 0 {
			if err := f.Truncate(start + int64(newline) + 1); err != nil {
				return err
			}
			if err := f.Sync(); err != nil {
				return err
			}
			_, err := f.Seek(0, io.SeekEnd)
			return err
		}
		end = start
	}

	if err := f.Truncate(0); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	_, err = f.Seek(0, io.SeekEnd)
	return err
}

// Write marshals one JSON record and persists it before printing it.
func (w *Writer) Write(record any) error {
	line, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("marshal journal record: %w", err)
	}
	line = append(line, '\n')
	if w.file != nil {
		if n, err := w.file.Write(line); err != nil {
			return fmt.Errorf("append journal: %w", err)
		} else if n != len(line) {
			return io.ErrShortWrite
		}
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("sync journal: %w", err)
		}
	}
	n, err := w.output.Write(line)
	if err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	if n != len(line) {
		return io.ErrShortWrite
	}
	return nil
}

// Close closes the optional journal.
func (w *Writer) Close() error {
	if w.file != nil {
		return w.file.Close()
	}
	return nil
}
