package writequeue

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	p "qingbook/internal/platform"
	messagepb "qingbook/internal/services/message/proto"
)

func testConfig() Config {
	return Config{Seeds: []string{"broker:9092"}, Topic: Topic, Keys: "first:" + p.Random(32), Partitions: 2, MaxLag: 8, Timeout: time.Second}
}
func testCodec(t *testing.T, c Config) *codec {
	t.Helper()
	out, err := c.codec()
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func exampleCommand() Command {
	return Command{UID: "u-private", Trace: "trace-value", Parent: "trace-parent", CreatedAt: p.Now(), Send: &messagepb.Send{
		ConversationId: "g-private", MembershipEpoch: 3, ClientMsgId: "client-private", Type: "text", Text: "私有消息 private body",
		ReplyTo: "quoted-private", MentionIds: []string{"mentioned-private"},
	}}
}

func TestRejectInvalidConfiguration(t *testing.T) {
	c := testConfig()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, keys := range []string{"", "plaintext", "id:short", "id:" + strings.Repeat("z", 64), "id!*:" + p.Random(32), c.Keys + "," + c.Keys} {
		bad := c
		bad.Keys = keys
		if err := bad.Validate(); err == nil || (len(keys) > 0 && strings.Contains(err.Error(), keys)) {
			t.Fatal("invalid key accepted or exposed")
		}
	}
	for _, topic := range []string{"", ".", "..", "__consumer_offsets", "qs.events.v1", "contains space"} {
		bad := c
		bad.Topic = topic
		if err := bad.Validate(); err == nil {
			t.Fatal("invalid topic accepted")
		}
	}
}

func TestCommandConfidentialityAndRotation(t *testing.T) {
	cfg := testConfig()
	old := testCodec(t, cfg)
	m := exampleCommand()
	r, digest, err := old.encode(m, 2)
	if err != nil || digest != p.Digest(m.Send) || len(r.Headers) != 0 {
		t.Fatalf("encode: %v", err)
	}
	for _, s := range []string{m.UID, m.Trace, m.Parent, m.Send.ClientMsgId, m.Send.ConversationId, m.Send.Text, m.Send.ReplyTo, m.Send.MentionIds[0]} {
		if bytes.Contains(r.Value, []byte(s)) || bytes.Contains(r.Key, []byte(s)) {
			t.Fatal("plain data in broker record")
		}
	}
	repeated, _, err := old.encode(m, 2)
	if err != nil || !bytes.Equal(r.Key, repeated.Key) || bytes.Equal(r.Value, repeated.Value) {
		t.Fatal("route or nonce reuse")
	}
	cfg.Keys = "new:" + p.Random(32) + "," + cfg.Keys
	rotated := testCodec(t, cfg)
	got, err := rotated.decode(r, 2)
	if err != nil || !proto.Equal(m.Send, got.Send) || m.CreatedAt != got.CreatedAt || m.Parent != got.Parent {
		t.Fatal("rotation failed")
	}
	if id := p.Who(got.Context(t.Context())); id.UID != m.UID || id.Trace != m.Trace || id.Session != "" {
		t.Fatal("identity not preserved")
	}
	newRecord, _, err := rotated.encode(m, 2)
	if err != nil || !bytes.Equal(newRecord.Key, r.Key) || newRecord.Partition != r.Partition {
		t.Fatal("routing changed on rotation")
	}
	if _, err := old.decode(newRecord, 2); err == nil {
		t.Fatal("unknown key accepted")
	}

	for _, edit := range []func(*kgo.Record){
		func(r *kgo.Record) { r.Partition ^= 1 },
		func(r *kgo.Record) { r.Topic += "other" },
		func(r *kgo.Record) { r.Headers = []kgo.RecordHeader{{Key: "unexpected"}} },
		func(r *kgo.Record) { r.Key = bytes.Clone(r.Key); r.Key[len(r.Key)-1] ^= 1 },
		func(r *kgo.Record) { r.Key = nil },
		func(r *kgo.Record) { r.Value = bytes.Clone(r.Value); r.Value[len(r.Value)-1] ^= 1 },
		func(r *kgo.Record) { r.Value = []byte{1, 99} },
		func(r *kgo.Record) { r.Value = make([]byte, maxRecord+1) },
	} {
		bad := *r
		edit(&bad)
		if _, err := rotated.decode(&bad, 2); err != errEnvelope {
			t.Fatal("accepted corrupted command")
		}
	}
	if _, err := rotated.decode(r, 4); err == nil {
		t.Fatal("changed partition count accepted")
	}
}

func TestReceiptBoundToSenderAndDigest(t *testing.T) {
	cfg := testConfig()
	old := testCodec(t, cfg)
	m := exampleCommand()
	d := p.Digest(m.Send)
	ack := old.receipt(m, d)
	cfg.Keys = "next:" + p.Random(32) + "," + cfg.Keys
	q := Producer{codec: testCodec(t, cfg)}
	if v, err := q.Verify(ack.Token, m.UID, m.Send.ConversationId, m.Send.ClientMsgId); err != nil || v != ack || v.Digest != d {
		t.Fatal("receipt failed after rotation")
	}
	for _, args := range [][4]string{
		{ack.Token, "another", m.Send.ConversationId, m.Send.ClientMsgId},
		{ack.Token, m.UID, "another", m.Send.ClientMsgId},
		{ack.Token, m.UID, m.Send.ConversationId, "another"},
		{ack.Token + "\n", m.UID, m.Send.ConversationId, m.Send.ClientMsgId},
		{ack.Token[:len(ack.Token)-1], m.UID, m.Send.ConversationId, m.Send.ClientMsgId},
		{strings.Repeat("a", maxToken+1), m.UID, m.Send.ConversationId, m.Send.ClientMsgId},
	} {
		if _, err := q.Verify(args[0], args[1], args[2], args[3]); err != p.Invalid {
			t.Fatal("receipt binding check failed")
		}
	}
	cfg.Topic = "other"
	q.codec = testCodec(t, cfg)
	if _, err := q.Verify(ack.Token, m.UID, m.Send.ConversationId, m.Send.ClientMsgId); err != p.Invalid {
		t.Fatal("cross-topic receipt accepted")
	}
}

func TestMaxCommand(t *testing.T) {
	m := exampleCommand()
	m.Send.Text = strings.Repeat("🥝", 4096)
	m.Send.MentionIds = make([]string, 100)
	for i := range m.Send.MentionIds {
		m.Send.MentionIds[i] = strings.Repeat("a", 80)
	}
	c := testCodec(t, testConfig())
	r, _, err := c.encode(m, 2)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := c.decode(r, 2); err != nil || !proto.Equal(out.Send, m.Send) {
		t.Fatal("maximum valid command failed")
	}
	m.Send.Text += "!"
	if _, _, err := c.encode(m, 2); err != p.Invalid {
		t.Fatal("invalid body accepted")
	}
}
