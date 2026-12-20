//go:build memorylive

package vector

import (
	"os"
	"testing"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
)

// Use a disposable, empty test database and a private Qdrant instance. The
// test creates a randomly named collection and never targets the app's index.
func TestMemoryLive(t *testing.T) {
	if os.Getenv("QS_TEST_MEMORY_LIVE") != "1" || os.Getenv("QS_TEST_MEMORY_MYSQL_DSN") == "" {
		t.Fatal("requires a disposable MySQL database and isolated BGE and Qdrant instances")
	}
	cfg := Config{
		QdrantURL: os.Getenv("QS_TEST_MEMORY_QDRANT_URL"), QdrantKey: os.Getenv("QS_TEST_MEMORY_WRITE_KEY"),
		EncoderURL: os.Getenv("QS_TEST_MEMORY_ENCODER_URL"), EncoderKey: os.Getenv("QS_TEST_MEMORY_ENCODER_KEY"),
		Collection: "qb_test_" + p.Random(12),
	}
	writer, err := New(cfg)
	if err != nil || writer == nil {
		t.Fatal("invalid memory test configuration")
	}
	defer writer.Close()
	cfg.QdrantKey = os.Getenv("QS_TEST_MEMORY_READ_KEY")
	reader, err := New(cfg)
	checkError(t, err)
	defer reader.Close()
	db := openDatabase(t, os.Getenv("QS_TEST_MEMORY_MYSQL_DSN"))
	w := Worker{DB: db, Client: writer}
	ctx := t.Context()
	checkError(t, w.Sync(ctx))
	defer func() { checkError(t, writer.call(ctx, "DELETE", writer.collection, nil, nil)) }()
	user, other := p.ID("alice"), p.ID("bob")
	f := addPreference(t, db, user, "我平时不吃辣")
	g := addPreference(t, db, other, "我爱吃辣")
	checkError(t, w.Sync(ctx))
	if err = reader.erase(ctx, g.ID); err == nil {
		t.Fatal("query credential has write access")
	}
	scores, err := reader.Query(ctx, user, f.Epoch, "晚饭可以吃麻辣烫吗？")
	checkError(t, err)
	if _, ok := scores[f.ID]; !ok || len(scores) != 1 {
		t.Fatal("missing or cross-user point")
	}
	scores, err = reader.Query(ctx, user, f.Epoch+2, "晚饭可以吃麻辣烫吗？")
	checkError(t, err)
	if len(scores) != 0 {
		t.Fatal("consent generations mixed")
	}
	// An operator may restore an empty index. A due inventory row repairs it.
	checkError(t, writer.erase(ctx, f.ID))
	checkError(t, db.Model(&memory.Job{}).Where(p.Fields{"job_id": f.ID}).Update("due_at", p.Now()).Error)
	checkError(t, w.Sync(ctx))
	found, err := reader.exists(ctx, f)
	if err != nil || !found {
		t.Fatal("missing point after repair", err)
	}
	// Simulate a resurrected point from an older Qdrant snapshot.
	orphan := f
	orphan.ID = p.Random(16)
	embedding, err := writer.encode(ctx, orphan.Text)
	checkError(t, err)
	checkError(t, writer.put(ctx, orphan, embedding))
	checkError(t, w.Reconcile(ctx))
	checkError(t, w.Sync(ctx))
	if present, err := reader.exists(ctx, orphan); err != nil || present {
		t.Fatal("restored orphan survived reconciliation", err)
	}
	disable(t, db, user)
	recent := addPreference(t, db, user, "我只吃微辣")
	if recent.ID == f.ID || recent.Epoch == f.Epoch {
		t.Fatal("revoked ID or epoch reused")
	}
	checkError(t, w.Sync(ctx))
	for _, row := range []memory.Fact{f, g, recent} {
		found, err = reader.exists(ctx, row)
		if err != nil || found != (row.ID != f.ID) {
			t.Fatal("incorrect erasure scope after reauthorization", err)
		}
	}
	disable(t, db, user)
	disable(t, db, other)
	checkError(t, w.Sync(ctx))
}
