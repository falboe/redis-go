package store

import (
	"context"
	"time"
)

const (
	cleanerCheckFrequency = 2 * time.Second
	cleanerBatchSize      = 20
)

func (s *Store) StartCleaner(ctx context.Context) {
	ticker := time.NewTicker(cleanerCheckFrequency)
	go func() {
		for {
			select {
			case <-ticker.C:
				s.checkExpiredKeys()
			case <-ctx.Done():
				ticker.Stop()
				return
			}
		}
	}()
}

func (s *Store) checkExpiredKeys() {
	now := time.Now()
	keysToDelete := make([]string, 0)

	i := 0
	s.mu.RLock()
	for key, entry := range s.data {
		if i >= cleanerBatchSize {
			break
		}
		if !entry.Expiry.IsZero() && now.After(entry.Expiry) {
			keysToDelete = append(keysToDelete, key)
		}
		i++
	}
	s.mu.RUnlock()
	if len(keysToDelete) == 0 {
		return
	}

	s.mu.Lock()
	for _, key := range keysToDelete {
		delete(s.data, key)
	}
	s.mu.Unlock()
}
