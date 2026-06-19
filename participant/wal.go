package main

import (
	"os"
	"sync"
	"encoding/json"
	"io"
)

type WALEntryType string

const (
	EntryPrepared WALEntryType = "PREPARED"
	EntryCommit   WALEntryType = "COMMIT"
	EntryAbort    WALEntryType = "ABORT"
)

// WALEntry is one record in the participant's log.
// Writes is only present in PREPARED entries — it's what we'll apply on commit.
type WALEntry struct {
	Type   WALEntryType      `json:"type"`
	TxnID  string            `json:"txn_id"`
	Writes map[string]string `json:"writes,omitempty"`
}

// WAL is the participant's write-ahead log — newline-delimited JSON records.
//
// Why fsync on every write?
// Without it, the OS may buffer the write in memory. A crash before flush means
// the PREPARED promise is lost and the participant can't honor it on restart.
// (DDIA Ch. 7 — durability requires writes to survive crashes, not just reach memory.)
type WAL struct {
	mu   sync.Mutex
	file *os.File
}

// OpenWAL opens (or creates) the WAL file at path.
func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{file: f}, nil
}

// Append writes entry as a JSON line and calls fsync before returning.
func (w *WAL) Append(entry WALEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if _, err := w.file.Write(data); err != nil {
		return err 
	}
	return w.file.Sync()
}

// ReadAll reads every WALEntry from the beginning of the file.
// Used at startup to reconstruct in-flight transaction state.
func (w *WAL) ReadAll() ([]WALEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	var entries []WALEntry 
	dec := json.NewDecoder(w.file)
	for {
		var entry WALEntry 
		if err := dec.Decode(&entry); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil 
}
