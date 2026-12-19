package events

import (
	"encoding/json"
	"hash/crc32"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/nats-io/nats.go"

	p "qingbook/internal/platform"
)

// Both sides use this fixed subject layout. Routing depends only on which
// users are local to a gateway, never on a cached view of who is in a group.
const groupBuckets = 32

func bucketFor(uid string) int {
	return int(crc32.ChecksumIEEE([]byte(uid)) % groupBuckets)
}

func bucketSubject(bucket int) string {
	return "notify.batch." + strconv.Itoa(bucket)
}

func (b *NATS) publishGroup(group groupHint) error {
	if !b.nc.IsConnected() {
		return errOffline
	}
	var buckets [groupBuckets][]string
	for _, uid := range group.Users {
		i := bucketFor(uid)
		buckets[i] = append(buckets[i], uid)
	}
	for i, users := range buckets {
		if len(users) == 0 {
			continue
		}
		body, err := json.Marshal(groupHint{Hint: group.Hint, Users: users})
		if err != nil {
			return err
		}
		if err = b.nc.Publish(bucketSubject(i), body); err != nil {
			return err
		}
		p.Count("nats_batch_publish")
		p.Add("nats_batch_recipients", len(users))
	}
	return nil
}

// Each hub registers once per local user. Keying by the direct subscription
// also handles two hubs sharing a bus and a reconnect racing an unsubscribe.
type bucketInterest struct {
	mu    sync.Mutex
	sub   *nats.Subscription
	users map[string][]bucketListener
}

type bucketListener struct {
	direct *nats.Subscription
	notify func(Hint)
}

func (b *bucketInterest) add(nc *nats.Conn, bucket int, uid string, direct *nats.Subscription, fn func(Hint)) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sub == nil {
		sub, err := nc.Subscribe(bucketSubject(bucket), b.receive)
		if err != nil {
			return err
		}
		b.sub = sub
		b.users = make(map[string][]bucketListener)
	}
	b.users[uid] = append(b.users[uid], bucketListener{direct: direct, notify: fn})
	return nil
}

func (b *bucketInterest) remove(uid string, direct *nats.Subscription) {
	b.mu.Lock()
	defer b.mu.Unlock()
	listeners := slices.DeleteFunc(b.users[uid], func(l bucketListener) bool { return l.direct == direct })
	if len(listeners) == 0 {
		delete(b.users, uid)
	} else {
		b.users[uid] = listeners
	}
	if len(b.users) == 0 && b.sub != nil {
		_ = b.sub.Unsubscribe()
		b.sub = nil
		b.users = nil
	}
}

func (b *bucketInterest) receive(msg *nats.Msg) {
	var group groupHint
	if json.Unmarshal(msg.Data, &group) != nil || len(group.Users) == 0 || len(group.Users) > fanoutLimit ||
		group.Hint.Kind != "conversation.changed" || group.Hint.Seq < 1 || !strings.HasPrefix(group.Hint.CID, "g-") || !p.ValidID(group.Hint.CID) {
		p.Count("bad_hint")
		return
	}
	p.Count("gateway_batch_receive")
	// Sharing a bucket grants no visibility. Intersect the exact list from
	// Group with the local index, then release the lock before any callbacks.
	// Only the hint ever crosses the WebSocket boundary.
	b.mu.Lock()
	if msg.Sub != b.sub {
		b.mu.Unlock()
		return
	}
	n := min(len(group.Users), len(b.users))
	deliver := make([]func(Hint), 0, n)
	seen := make(map[string]struct{}, n)
	for _, uid := range group.Users {
		listeners := b.users[uid]
		if len(listeners) == 0 {
			continue
		}
		if _, sent := seen[uid]; sent {
			continue
		}
		seen[uid] = struct{}{}
		for _, listener := range listeners {
			deliver = append(deliver, listener.notify)
		}
	}
	b.mu.Unlock()
	p.Add("gateway_batch_matches", len(deliver))
	for _, fn := range deliver {
		fn(group.Hint)
	}
}
