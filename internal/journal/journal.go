// Package journal provides an optional append-only JSON Lines audit log.
package journal

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
)

// Writer persists records before mirroring them to the requested output.
type Writer struct {
	file   *os.File
	output io.Writer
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
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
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
	w.file = f
	return w, nil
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
