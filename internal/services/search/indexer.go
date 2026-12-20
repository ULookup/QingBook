package search

import (
	"context"
	"maps"
	"slices"
	"time"

	"google.golang.org/grpc"

	p "qingbook/internal/platform"
	storepb "qingbook/internal/services/message-store/proto"
	searchpb "qingbook/internal/services/search/proto"
	spacepb "qingbook/internal/services/space/proto"
)

type Indexer struct {
	*Service
	space spacepb.SpaceClient
	store storepb.MessageStoreClient
	token string
}

func (s *Service) Indexer(space spacepb.SpaceClient, store storepb.MessageStoreClient, token string) *Indexer {
	return &Indexer{Service: s, space: space, store: store, token: token}
}

const (
	pageSize      = 100
	sourceTimeout = 15 * time.Second
)

type readSource func(context.Context, *searchpb.IndexRead, ...grpc.CallOption) (*searchpb.IndexBatch, error)

func readPage(ctx context.Context, read readSource, r *searchpb.IndexRead) (*searchpb.IndexBatch, error) {
	ctx, cancel := context.WithTimeout(ctx, sourceTimeout)
	defer cancel()
	r.Limit = pageSize
	page, err := read(ctx, r)
	if err != nil || page == nil || len(page.Documents) > pageSize || page.Next != "" && page.Next == r.Cursor {
		return nil, p.Unavailable
	}
	return page, nil
}

type pending struct {
	*Indexer
	generations map[string]string
	repair      bool
	docs        []write
	through     map[string]int64
	started     time.Time
}

func (x *Indexer) batch(repair bool) *pending {
	generations, _ := x.generations.Load().(map[string]string)
	return &pending{Indexer: x, generations: generations, repair: repair, through: map[string]int64{}, started: time.Now()}
}

func (b *pending) append(ctx context.Context, cid string, docs []*searchpb.Document, through int64) error {
	for _, d := range docs {
		if !p.ValidID(d.GetId()) || d.ConversationId != cid || d.Version < 1 || d.Version < d.Seq ||
			(cid == "" && d.Seq != 0 || cid != "" && d.Seq < 1) {
			return p.Unavailable
		}
		w := write{ref: b.document(cid, d.Id), version: d.Version}
		if d.Active {
			if d.CreatedAt < 1 || d.Text != "" && !p.ValidText(d.Text, 4096) {
				return p.Unavailable
			}
			w.body = content{Active: true, ID: d.Id, CID: cid, Text: d.Text, CreatedAt: d.CreatedAt, Seq: d.Seq}
		}
		b.docs = append(b.docs, w)
	}
	if through > 0 {
		b.through[cid] = through
	}
	// Bound both memory and redo work. Several cold pages can otherwise
	// exhaust the consumer's deadline before the batch gets a checkpoint.
	if len(b.docs) >= 500 || len(b.through) >= 500 || time.Since(b.started) >= 5*time.Second {
		return b.flush(ctx)
	}
	return nil
}

func (b *pending) publish(ctx context.Context, writes []write, checkpoint bool) error {
	for i, w := range writes {
		generation := b.generations[w.Index]
		if generation == "" {
			return p.Unavailable
		}
		if checkpoint {
			writes[i].body.Generation = generation
		}
	}
	if b.repair {
		var err error
		writes, err = b.missing(ctx, writes, checkpoint)
		if err != nil {
			return err
		}
	}
	return b.bulk(ctx, writes, checkpoint)
}

// The two publication steps must be ordered even on retry. A crash between
// them leaves searchable documents behind the boundary, which is harmless.
// A checkpoint in the document bulk could succeed despite an item failure.
func (b *pending) flush(ctx context.Context) error {
	if err := b.publish(ctx, b.docs, false); err != nil {
		return err
	}
	var confirmed []*searchpb.Document
	for _, w := range b.docs {
		if w.Index == b.posts {
			confirmed = append(confirmed, &searchpb.Document{Id: w.ID, Version: w.version})
		}
	}
	for group := range slices.Chunk(confirmed, pageSize) {
		ack, cancel := context.WithTimeout(ctx, sourceTimeout)
		_, err := b.space.ConfirmPostIndex(ack, &searchpb.IndexBatch{Documents: group})
		cancel()
		if err != nil {
			return p.Unavailable
		}
	}
	marks := make([]write, 0, len(b.through))
	for cid, v := range b.through {
		marks = append(marks, write{ref: b.checkpoint(cid), version: v})
	}
	if err := b.publish(ctx, marks, true); err != nil {
		return err
	}
	b.docs = nil
	clear(b.through)
	b.started = time.Now()
	return nil
}

func (b *pending) byID(ctx context.Context, cid string, targets map[string]int64) error {
	if len(targets) == 0 {
		return nil
	}
	var read readSource
	if cid == "" {
		read = b.space.ReadPostIndex
	} else {
		read = b.store.ReadMessageIndex
	}
	for ids := range slices.Chunk(slices.Sorted(maps.Keys(targets)), pageSize) {
		page, err := readPage(ctx, read, &searchpb.IndexRead{ConversationId: cid, Ids: ids})
		if err != nil || len(page.GetDocuments()) != len(ids) {
			return p.Unavailable
		}
		for _, doc := range page.Documents {
			version, ok := targets[doc.GetId()]
			if !ok || doc.Version < version || cid != "" && doc.Active {
				return p.Unavailable
			}
			delete(targets, doc.Id)
		}
		if err := b.append(ctx, cid, page.Documents, 0); err != nil {
			return err
		}
	}
	return nil
}

type changes struct {
	head     int64
	recalls  map[string]int64
	messages map[int64]string
}

// Only the store can certify gaps (e.g. reaction positions) and hydrate cold
// messages after event-log pruning. A high event sequence is only a target.
func (b *pending) advance(ctx context.Context, cid string, after int64, todo changes) error {
	for after < todo.head {
		page, err := readPage(ctx, b.store.ReadMessageIndex, &searchpb.IndexRead{
			ConversationId: cid, AfterSeq: after, ThroughSeq: todo.head,
		})
		if err != nil || page.GetThroughSeq() <= after || page.ThroughSeq > todo.head {
			return p.Unavailable
		}
		prev := after
		for _, doc := range page.Documents {
			if doc.GetSeq() <= prev || doc.Seq > page.ThroughSeq {
				return p.Unavailable
			}
			if id, ok := todo.messages[doc.Seq]; ok && (id == "" || id == doc.Id) {
				delete(todo.messages, doc.Seq)
			}
			prev = doc.Seq
		}
		for seq := range todo.messages {
			if seq > after && seq <= page.ThroughSeq {
				return p.Unavailable
			}
		}
		if err := b.append(ctx, cid, page.Documents, page.ThroughSeq); err != nil {
			return err
		}
		after = page.ThroughSeq
	}
	return nil
}

// Handle coalesces a Kafka batch. Old or out-of-order recalls must also
// replace the original document even if a newer event advanced the prefix.
func (x *Indexer) Handle(ctx context.Context, batch []p.Event) error {
	posts := map[string]int64{}
	conversations := map[string]*changes{}
	for _, event := range batch {
		switch event.Kind {
		case "post.changed":
			if !p.ValidID(event.Key) || event.Version < 1 {
				return p.Invalid
			}
			posts[event.Key] = max(posts[event.Key], event.Version)
		case "conversation.changed":
			if !p.ValidID(event.CID) || event.Seq < 1 {
				return p.Invalid
			}
			todo := conversations[event.CID]
			if todo == nil {
				todo = &changes{recalls: map[string]int64{}, messages: map[int64]string{}}
				conversations[event.CID] = todo
			}
			todo.head = max(todo.head, event.Seq)
			switch event.Change {
			case "message":
				todo.messages[event.Seq] = event.Reference
			case "recall":
				if !p.ValidID(event.Reference) {
					return p.Invalid
				}
				todo.recalls[event.Reference] = max(todo.recalls[event.Reference], event.Seq)
			}
		}
	}
	ctx = p.WithIndexReader(ctx, x.token)
	b := x.batch(false)
	if err := b.byID(ctx, "", posts); err != nil {
		return err
	}
	cids := slices.Sorted(maps.Keys(conversations))
	refs := make([]ref, len(cids))
	for i, cid := range cids {
		refs[i] = x.checkpoint(cid)
	}
	versions, err := x.versions(ctx, refs, true)
	if err != nil {
		return err
	}
	for i, cid := range cids {
		todo := conversations[cid]
		if err := b.byID(ctx, cid, todo.recalls); err != nil {
			return err
		}
		if err := b.advance(ctx, cid, versions[i].Version, *todo); err != nil {
			return err
		}
	}
	return b.flush(ctx)
}

// Reconcile walks both authorities from the beginning, including tombstones
// and inactive conversations. Existing checkpoints are not evidence that an
// individual document survived a partial restore. External versions fence a
// concurrent live writer and keep each conversation's progress monotonic.
func (x *Indexer) Reconcile(ctx context.Context) error {
	ctx = p.WithIndexReader(ctx, x.token)
	b := x.batch(true)
	for cursor := ""; ; {
		page, err := readPage(ctx, x.space.ReadPostIndex, &searchpb.IndexRead{Cursor: cursor})
		if err != nil {
			return err
		}
		if err := b.append(ctx, "", page.Documents, 0); err != nil {
			return err
		}
		cursor = page.Next
		if cursor == "" {
			break
		}
	}
	if err := b.flush(ctx); err != nil {
		return err
	}
	if err := b.publish(ctx, []write{{ref: x.ready(), version: 1}}, true); err != nil {
		return err
	}
	for cursor := ""; ; {
		page, err := readPage(ctx, x.store.ReadMessageIndex, &searchpb.IndexRead{Cursor: cursor})
		if err != nil {
			return err
		}
		for _, h := range page.Documents {
			if !p.ValidID(h.GetConversationId()) || h.Seq < 0 {
				return p.Unavailable
			}
			if err := b.advance(ctx, h.ConversationId, 0, changes{head: h.Seq}); err != nil {
				return err
			}
		}
		cursor = page.Next
		if cursor == "" {
			return b.flush(ctx)
		}
	}
}
