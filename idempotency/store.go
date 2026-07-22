package idempotency

import (
	"sync"
	"time"
)

type action uint8

const (
	execute action = iota
	wait
	replay
	conflict
	atCapacity
)

type entry struct {
	fingerprint string
	done        chan struct{}
	inFlight    bool
	completedAt time.Time
	response    recordedResponse
}

type store struct {
	mu         sync.Mutex
	entries    map[string]*entry
	ttl        time.Duration
	maxEntries int
}

func newStore(maxEntries int, ttlSeconds int64) *store {
	if maxEntries <= 0 {
		maxEntries = 1_000
	}
	if ttlSeconds <= 0 {
		ttlSeconds = 3_600
	}
	return &store{entries: make(map[string]*entry), maxEntries: maxEntries, ttl: time.Duration(ttlSeconds) * time.Second}
}

func (s *store) begin(key, fingerprint string) (*entry, action) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanupLocked(time.Now())
	if current, ok := s.entries[key]; ok {
		if current.fingerprint != fingerprint {
			return current, conflict
		}
		if current.inFlight {
			return current, wait
		}
		return current, replay
	}
	if len(s.entries) >= s.maxEntries {
		return nil, atCapacity
	}
	entry := &entry{fingerprint: fingerprint, done: make(chan struct{}), inFlight: true}
	s.entries[key] = entry
	return entry, execute
}

func (s *store) finish(key string, entry *entry, response recordedResponse, cache bool) {
	s.mu.Lock()
	entry.response = response
	entry.inFlight = false
	entry.completedAt = time.Now()
	if !cache && s.entries[key] == entry {
		delete(s.entries, key)
	}
	close(entry.done)
	s.mu.Unlock()
}

func (s *store) cleanupLocked(now time.Time) {
	for key, entry := range s.entries {
		if !entry.inFlight && now.Sub(entry.completedAt) >= s.ttl {
			delete(s.entries, key)
		}
	}
	for len(s.entries) >= s.maxEntries {
		var oldestKey string
		var oldest time.Time
		for key, entry := range s.entries {
			if entry.inFlight {
				continue
			}
			if oldestKey == "" || entry.completedAt.Before(oldest) {
				oldestKey, oldest = key, entry.completedAt
			}
		}
		if oldestKey == "" { // never discard in-progress work
			return
		}
		delete(s.entries, oldestKey)
	}
}
