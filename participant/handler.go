package main

import (
	"encoding/json"
	"net/http"
)

type PrepareRequest struct {
	TxnID  string            `json:"txn_id"`
	Writes map[string]string `json:"writes"`
}

type PrepareResponse struct {
	Vote   string `json:"vote"`
	Reason string `json:"reason,omitempty"`
}

type CommitAbortRequest struct {
	TxnID string `json:"txn_id"`
}

// Participant wires the store and WAL together and serves HTTP.
// inFlight tracks prepared-but-not-yet-resolved transactions: txnID → writes.
type Participant struct {
	store    *Store
	wal      *WAL
	inFlight map[string]map[string]string
}

func NewParticipant(store *Store, wal *WAL) (*Participant, error) {
	p := &Participant{
		store:    store,
		wal:      wal,
		inFlight: make(map[string]map[string]string),
	}
	if err := p.loadState(); err != nil {
		return nil, err
	}
	return p, nil
}

// loadState replays the WAL on startup to rebuild inFlight and re-acquire locks
// for any transaction that was prepared but never committed or aborted.
//
// Why re-acquire locks on restart?
// The participant promised those keys are reserved until the coordinator decides.
// Releasing them on restart would let another transaction overwrite them before
// the in-doubt transaction is resolved — violating atomicity. (DDIA Ch. 9.)
func (p *Participant) loadState() error {
	// TODO: replace _ with entries
	entries, err := p.wal.ReadAll()
	if err != nil {
		return err
	}

	prepared := make(map[string]map[string]string)
	resolved := make(map[string]bool)
	for _, e := range entries {
		switch e.Type {
		case EntryPrepared:
			prepared[e.TxnID] = e.Writes 
		case EntryCommit, EntryAbort:
			resolved[e.TxnID] = true
		}
	}
	for txnID, writes := range prepared {
		if !resolved[txnID] {
			p.inFlight[txnID] = writes 
			for key := range writes {
				p.store.LockExclusive(key)
			}
		}
	}
	return nil
}

// HandlePrepare — phase 1 of 2PC.
// Acquires locks, writes PREPARED to WAL, stores writes in inFlight, votes yes.
// The WAL write must succeed before we vote yes — it's the durability promise.
func (p *Participant) HandlePrepare(w http.ResponseWriter, r *http.Request) {
	var req PrepareRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	for key := range req.Writes {
		p.store.LockExclusive(key)
	}
	if err := p.wal.Append(WALEntry{Type: EntryPrepared, TxnID: req.TxnID, Writes: req.Writes}); err != nil {
		for key := range req.Writes {
			p.store.UnlockExclusive(key)
		} 
		json.NewEncoder(w).Encode(PrepareResponse{Vote: "no", Reason: err.Error()})
		return
	}
	p.inFlight[req.TxnID] = req.Writes 
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(PrepareResponse{Vote: "yes"})
}

// HandleCommit — phase 2 (commit path).
// Applies writes to the store, logs COMMIT, releases locks.
func (p *Participant) HandleCommit(w http.ResponseWriter, r *http.Request) {
	var req CommitAbortRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	writes, ok := p.inFlight[req.TxnID]
	if !ok {
		http.Error(w, "unknown transaction", http.StatusNotFound)
		return
	}
	for key, value := range writes {
		p.store.Set(key, value)
	}
	p.wal.Append(WALEntry{Type: EntryCommit, TxnID: req.TxnID})
	for key := range writes {
		p.store.UnlockExclusive(key)
	}
	delete(p.inFlight, req.TxnID)
	w.WriteHeader(http.StatusOK)
}

// HandleAbort — phase 2 (abort path).
// Logs ABORT, releases locks. Idempotent: returns 200 if already aborted.
func (p *Participant) HandleAbort(w http.ResponseWriter, r *http.Request) {
	var req CommitAbortRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	writes, ok := p.inFlight[req.TxnID]
	if !ok {
		w.WriteHeader(http.StatusOK) 
		return
	}
	p.wal.Append(WALEntry{Type: EntryAbort, TxnID: req.TxnID})
	for key := range writes {
		p.store.UnlockExclusive(key)
	}
	delete(p.inFlight, req.TxnID)
	w.WriteHeader(http.StatusOK)
}
