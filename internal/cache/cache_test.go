package cache

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestSealedBatches(t *testing.T) {
	db := miniredis.RunT(t)
	r := redis.NewClient(&redis.Options{Addr: db.Addr(), MaxRetries: -1})
	t.Cleanup(func() { r.Close() })
	s, err := New(r, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	// miniredis decodes every pipeline in Go under the race detector.
	s.budget = 2 * time.Second
	var keys []string
	data := map[string][]byte{}
	for i := 0; i < maxBatch*2+1; i++ {
		k := fmt.Sprintf("test:%d", i)
		keys = append(keys, k)
		data[k] = []byte("private:" + k)
	}
	ctx := t.Context()
	SetMany(ctx, s, data, time.Minute)
	got := GetMany(ctx, s, keys)
	for k, v := range data {
		if string(got[k]) != string(v) {
			t.Fatal(k)
		}
	}
	raw, err := db.Get(keys[0])
	if err != nil || strings.Contains(raw, "private:") {
		t.Fatal("cleartext cache", err)
	}
	db.Set(keys[1], raw)
	db.Set(keys[2], "corrupted")
	if got = GetMany(ctx, s, keys); len(got) != len(data)-2 {
		t.Fatalf("bad cache accepted: %d", len(got))
	}
	db.FastForward(time.Minute)
	if Get(ctx, s, keys[0]) != nil {
		t.Fatal("expected expiry")
	}
	Set(ctx, nil, "disabled", []byte("x"), time.Minute)
	if Get(ctx, nil, "disabled") != nil {
		t.Fatal("disabled cache")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if Get(cancelled, s, "missing") != nil || !s.available() {
		t.Fatal("cancellation disabled caching")
	}
	db.Close()
	if Get(ctx, s, "offline") != nil || s.available() {
		t.Fatal("outage not handled")
	}
}
