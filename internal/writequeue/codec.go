// Package writequeue transports authorized sends on a dedicated, encrypted
// command topic. The public event topic still only carries invalidations.
package writequeue

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	p "qingbook/internal/platform"
	messagepb "qingbook/internal/services/message/proto"
)

const (
	Topic = "qs.message-writes.v1"
	Group = "qs-message-writer"

	// A 4096-rune text with 100 mentions fits in 32 KiB of protobuf.
	// Check the encrypted and serialized lengths before opening or decoding.
	maxBody   = 32 << 10
	maxRecord = 48 << 10
	maxToken  = 256
)

type Config struct {
	Seeds              []string
	Topic              string
	Keys               string // comma-separated id:hex-encoded-32-bytes, active key first
	Partitions         int    // zero discovers the initial count
	MaxLag             int
	MaxPartitionLag    int
	MaxConversationLag int
	MaxPendingAge      time.Duration
	BatchSize          int
	Timeout            time.Duration
}

var (
	topicName   = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)
	keyName     = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,32}$`)
	errConfig   = errors.New("invalid Kafka write queue configuration")
	errKeys     = errors.New("invalid Kafka write queue key ring")
	errEnvelope = errors.New("unreadable Kafka write envelope")
)

func (c Config) Validate() error {
	_, err := c.codec()
	return err
}

type codec struct {
	topic, active string
	keys          map[string]cipher.AEAD
}

func (c Config) codec() (*codec, error) {
	if len(c.Seeds) == 0 || !topicName.MatchString(c.Topic) || c.Topic == "." || c.Topic == ".." ||
		strings.HasPrefix(c.Topic, "__") || c.Topic == "qs.events.v1" ||
		c.Partitions < 0 || c.Partitions > math.MaxInt32 || c.MaxLag < 1 || c.Timeout <= 0 ||
		c.MaxPartitionLag < 0 || c.MaxConversationLag < 0 || c.MaxPendingAge < 0 ||
		c.BatchSize < 0 || c.BatchSize > 64 {
		return nil, errConfig
	}
	for _, seed := range c.Seeds {
		if seed == "" || strings.ContainsAny(seed, " \n\r\t@/") {
			return nil, errConfig
		}
	}
	out := &codec{topic: c.Topic, keys: make(map[string]cipher.AEAD)}
	for _, entry := range strings.Split(c.Keys, ",") {
		id, raw, ok := strings.Cut(entry, ":")
		if !ok || !keyName.MatchString(id) || len(raw) != 64 || out.keys[id] != nil {
			return nil, errKeys
		}
		key, err := hex.DecodeString(raw)
		if err != nil {
			return nil, errKeys
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, errKeys
		}
		out.keys[id], err = cipher.NewGCMWithRandomNonce(block)
		if err != nil {
			return nil, errKeys
		}
		if out.active == "" {
			out.active = id
		}
	}
	return out, nil
}

// Command is decrypted only at the writer. Session tokens, device IDs and
// arbitrary RPC metadata are deliberately excluded.
type Command struct {
	UID, Trace, Parent string
	Send               *messagepb.Send
	CreatedAt          int64
}

func (c Command) Context(ctx context.Context) context.Context {
	return p.WithIdentity(ctx, p.Identity{UID: c.UID, Trace: c.Trace})
}

type Receipt struct {
	Token, Digest string
	CreatedAt     int64
}

// The version, key ID and purpose are authenticated. A receipt cannot be
// copied to Kafka as a valid command, even when it uses the same key.
func (c *codec) aad(id, purpose, binding string) []byte {
	return []byte("qs.write.v1\x00" + c.topic + "\x00" + id + "\x00" + purpose + "\x00" + binding)
}

func (c *codec) seal(purpose, binding string, data []byte) []byte {
	header := append([]byte{1, byte(len(c.active))}, c.active...)
	return c.keys[c.active].Seal(header, nil, data, c.aad(c.active, purpose, binding))
}

func (c *codec) open(purpose, binding string, wire []byte) ([]byte, error) {
	if len(wire) < 2 || wire[0] != 1 || len(wire) < 2+int(wire[1]) {
		return nil, errEnvelope
	}
	n := 2 + int(wire[1])
	id := string(wire[2:n])
	aead := c.keys[id]
	if aead == nil {
		return nil, errEnvelope
	}
	data, err := aead.Open(nil, nil, wire[n:], c.aad(id, purpose, binding))
	if err != nil {
		return nil, errEnvelope
	}
	return data, nil
}

type envelope struct {
	UID, Trace, Parent string
	CreatedAt          int64
	Body               []byte // deterministic protobuf
}

// Keep the route independent of encryption key rotation. Bind both the
// partition count and the digest of the conversation ID to the ciphertext.
func partition(key []byte, count int) int32 {
	return int32(binary.BigEndian.Uint32(key[:4]) % uint32(count))
}

func route(key []byte, count int) string {
	return string(binary.BigEndian.AppendUint32(nil, uint32(count))) + string(key)
}

func validCommand(m Command) bool {
	s := m.Send
	return s != nil && p.ValidID(m.UID) && p.ValidID(s.ConversationId) && p.ValidID(s.ClientMsgId) &&
		m.CreatedAt > 0 && len(m.Trace) <= 128 && len(m.Parent) <= 128 && len(s.MentionIds) <= 100 &&
		s.Activity == nil && (s.Type == "" || s.Type == "text" || s.Type == "emoji") && p.ValidText(s.Text, 4096)
}

func (c *codec) encode(m Command, count int) (*kgo.Record, string, error) {
	if count < 1 || !validCommand(m) || proto.Size(m.Send) > maxBody {
		return nil, "", p.Invalid
	}
	body, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m.Send)
	if err != nil {
		return nil, "", p.Invalid
	}
	data, err := json.Marshal(envelope{m.UID, m.Trace, m.Parent, m.CreatedAt, body})
	if err != nil {
		return nil, "", p.Invalid
	}
	key := sha256.Sum256([]byte(m.Send.ConversationId))
	value := c.seal("command", route(key[:], count), data)
	if len(value) > maxRecord {
		return nil, "", p.Invalid
	}
	return &kgo.Record{Topic: c.topic, Key: key[:], Value: value, Partition: partition(key[:], count)}, p.Hash(body), nil
}

func (c *codec) decode(r *kgo.Record, count int) (Command, error) {
	if count < 1 || r == nil || r.Topic != c.topic || len(r.Headers) != 0 || len(r.Value) > maxRecord ||
		len(r.Key) != sha256.Size || r.Partition != partition(r.Key, count) {
		return Command{}, errEnvelope
	}
	data, err := c.open("command", route(r.Key, count), r.Value)
	if err != nil {
		return Command{}, errEnvelope
	}
	var env envelope
	if json.Unmarshal(data, &env) != nil || len(env.Body) > maxBody {
		return Command{}, errEnvelope
	}
	m := Command{UID: env.UID, Trace: env.Trace, Parent: env.Parent, CreatedAt: env.CreatedAt, Send: new(messagepb.Send)}
	if proto.Unmarshal(env.Body, m.Send) != nil || !validCommand(m) {
		return Command{}, errEnvelope
	}
	key := sha256.Sum256([]byte(m.Send.ConversationId))
	if !bytes.Equal(r.Key, key[:]) {
		return Command{}, errEnvelope
	}
	return m, nil
}

func (c *codec) receipt(m Command, digest string) Receipt {
	body := append(binary.BigEndian.AppendUint64(nil, uint64(m.CreatedAt)), digest...)
	binding := m.UID + "\x00" + m.Send.ConversationId + "\x00" + m.Send.ClientMsgId
	token := base64.RawURLEncoding.EncodeToString(c.seal("receipt", binding, body))
	return Receipt{Token: token, Digest: digest, CreatedAt: m.CreatedAt}
}

// Verify authenticates the broker acceptance for this identity and send key.
// Only the store can decide whether the corresponding write has committed.
func (q *Producer) Verify(token, uid, cid, clientID string) (Receipt, error) {
	if len(token) > maxToken || !p.ValidID(uid) || !p.ValidID(cid) || !p.ValidID(clientID) {
		return Receipt{}, p.Invalid
	}
	wire, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || strings.ContainsAny(token, "\n\r") {
		return Receipt{}, p.Invalid
	}
	data, err := q.codec.open("receipt", uid+"\x00"+cid+"\x00"+clientID, wire)
	if err != nil || len(data) != 8+2*sha256.Size {
		return Receipt{}, p.Invalid
	}
	return Receipt{Token: token, CreatedAt: int64(binary.BigEndian.Uint64(data)), Digest: string(data[8:])}, nil
}
