// Package cache stores disposable, versioned views. The caller must derive
// the key from current authoritative state, including visibility boundaries.
package cache

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	p "qingbook/internal/platform"
)

type Store struct {
	redis      *redis.Client
	aead       cipher.AEAD
	pauseUntil atomic.Int64
	budget     time.Duration
}

// Use independent keys for different services in production. Binding the
// complete Redis key protects against substitution across accounts, versions
// and objects. Expiry is for memory management, never an authorization check.
func New(client *redis.Client, key []byte) (*Store, error) {
	if client == nil || len(key) != 32 {
		return nil, errors.New("cache requires a Redis client and a 32-byte key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &Store{redis: client, aead: aead, budget: 40 * time.Millisecond}, nil
}

const (
	maxBatch = 128
	maxEntry = 1 << 20
)

func (s *Store) available() bool {
	return s != nil && s.pauseUntil.Load() <= p.Now()
}

func (s *Store) fail(parent context.Context) {
	if parent.Err() == nil {
		s.pauseUntil.Store(p.Now() + 1000)
		p.Count("cache_failure")
	}
}

func Get(ctx context.Context, s *Store, key string) []byte {
	if !s.available() {
		return nil
	}
	return GetMany(ctx, s, []string{key})[key]
}

// GetMany returns only valid hits. In a partial outage the caller can still
// use successful batches and query the authoritative source for the rest.
func GetMany(ctx context.Context, s *Store, keys []string) map[string][]byte {
	if len(keys) == 0 || !s.available() {
		return nil
	}
	short, cancel := context.WithTimeout(ctx, s.budget)
	defer cancel()
	hits := make(map[string][]byte, len(keys))
	for len(keys) > 0 {
		batch := keys[:min(len(keys), maxBatch)]
		keys = keys[len(batch):]
		values, err := s.redis.MGet(short, batch...).Result()
		if err != nil {
			s.fail(ctx)
			break
		}
		for i, value := range values {
			if value == nil {
				p.Count("cache_miss")
				continue
			}
			blob, ok := value.(string)
			if !ok || len(blob) > maxEntry+s.aead.Overhead() {
				p.Count("cache_invalid")
				continue
			}
			data, err := s.aead.Open(nil, nil, []byte(blob), []byte(batch[i]))
			if err != nil {
				p.Count("cache_invalid")
				continue
			}
			hits[batch[i]] = data
			p.Count("cache_hit")
		}
	}
	return hits
}

func Set(ctx context.Context, s *Store, key string, data []byte, ttl time.Duration) {
	if s.available() {
		SetMany(ctx, s, map[string][]byte{key: data}, ttl)
	}
}

func SetMany(ctx context.Context, s *Store, values map[string][]byte, ttl time.Duration) {
	if len(values) == 0 || ttl < time.Millisecond || !s.available() {
		return
	}
	short, cancel := context.WithTimeout(ctx, s.budget)
	defer cancel()
	pipe := s.redis.Pipeline()
	flush := func() bool {
		if pipe.Len() == 0 {
			return true
		}
		if _, err := pipe.Exec(short); err != nil {
			s.fail(ctx)
			return false
		}
		return true
	}
	size := 0
	for key, data := range values {
		if len(data) > maxEntry {
			p.Count("cache_oversized")
			continue
		}
		// Do not let a page of heavy previews produce a huge write pipeline.
		if pipe.Len() >= maxBatch || size+len(data) > 2*maxEntry {
			if !flush() {
				return
			}
			size = 0
		}
		size += len(data)
		blob := s.aead.Seal(nil, nil, data, []byte(key))
		pipe.Set(short, key, blob, ttl-rand.N(ttl/10))
	}
	flush()
}
