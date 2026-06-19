package main

import "sync"

// Store holds the participant's key-value data and a per-key lock map.
//
// Why separate locks per key instead of one big mutex on the whole store?
// Two transactions touching different keys should not block each other.
// A single store-wide lock would serialize *all* transactions — that's the
// bottleneck you're trying to avoid in any real database.
type Store struct {
	mu      sync.Mutex               // protects lockMap itself (not the data)
	lockMap map[string]*sync.RWMutex // one RWMutex per data key
	data    map[string]string
}

func NewStore() *Store {
	return &Store{
		lockMap: make(map[string]*sync.RWMutex),
		data:    make(map[string]string),
	}
}

// keyLock returns the RWMutex for key, creating one if it doesn't exist yet.
// Holds Store.mu only for the map lookup/insert, not while the caller does work.
func (s *Store) keyLock(key string) *sync.RWMutex {
	s.mu.Lock()
	defer s.mu.Unlock()

	mu, ok := s.lockMap[key] 
	if !ok {
		mu = &sync.RWMutex{}
		s.lockMap[key] = mu 
	}
	return mu 
}

// LockExclusive acquires an exclusive (write) lock on key.
func (s *Store) LockExclusive(key string) {
	s.keyLock(key).Lock()

}

// UnlockExclusive releases the exclusive lock on key.
func (s *Store) UnlockExclusive(key string) {
	s.keyLock(key).Unlock()
}

// Get returns the current committed value for key and whether it exists.
// Takes a read lock so it doesn't see partial writes from in-flight transactions.
func (s *Store) Get(key string) (string, bool) {
	mu := s.keyLock(key)
	mu.RLock()
	defer mu.RUnlock()

	v, ok := s.data[key]
	return v, ok
}

// Set writes key=value into the store.
// Caller must already hold the exclusive lock on key.
// Called during /commit — writes are not visible until then.
func (s *Store) Set(key, value string) {
	s.data[key] = value
}
