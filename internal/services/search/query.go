package search

import (
	"context"
	"net/http"
	"net/url"
	"unicode/utf8"

	p "qingbook/internal/platform"
	searchpb "qingbook/internal/services/search/proto"
)

func validQuery(q *searchpb.Query) bool {
	return q != nil && p.ValidText(q.Query, 128) && q.Limit >= 0 && q.FromTime >= 0 &&
		q.ToTime >= 0 && (q.ToTime == 0 || q.FromTime <= q.ToTime)
}

func (s *Service) FindPosts(ctx context.Context, q *searchpb.Query) (*searchpb.Hits, error) {
	if !validQuery(q) || q.ConversationId != "" || q.BeforeSeq != 0 || q.ThroughSeq != 0 ||
		q.BeforeTime < 0 || (q.BeforeTime == 0) != (q.BeforeId == "") || q.BeforeId != "" && !p.ValidID(q.BeforeId) {
		return nil, p.Invalid
	}
	// A new or rebuilt index must never silently truncate preexisting posts.
	state, err := s.versions(ctx, []ref{s.ready()}, true)
	if err != nil || state[0].Version != 1 {
		return nil, p.Unavailable
	}
	return s.find(ctx, q, 0, state[0].Fields.Generation[0])
}

func (s *Service) FindMessages(ctx context.Context, q *searchpb.Query) (*searchpb.Hits, error) {
	if !validQuery(q) || !p.ValidID(q.ConversationId) || q.BeforeSeq < 0 || q.ThroughSeq < 0 ||
		q.BeforeTime != 0 || q.BeforeId != "" {
		return nil, p.Invalid
	}
	state, err := s.versions(ctx, []ref{s.checkpoint(q.ConversationId)}, true)
	if err != nil {
		return nil, err
	}
	covered := state[0].Version
	if covered == 0 || q.ThroughSeq == 0 || q.BeforeSeq == 1 {
		return &searchpb.Hits{IndexedThrough: covered}, nil
	}
	return s.find(ctx, q, covered, state[0].Fields.Generation[0])
}

func (s *Service) find(ctx context.Context, q *searchpb.Query, covered int64, generation string) (*searchpb.Hits, error) {
	cid, limit := q.ConversationId, p.Limit(q.Limit)
	filters := []object{{"term": object{"active": true}}}
	if utf8.RuneCountInString(q.Query) == 1 {
		filters = append(filters, object{"term": object{"text.single": q.Query}})
	} else {
		filters = append(filters, object{"match_phrase": object{"text": q.Query}})
	}
	if q.FromTime != 0 || q.ToTime != 0 {
		times := object{"gte": q.FromTime}
		if q.ToTime != 0 {
			times["lte"] = q.ToTime
		}
		filters = append(filters, object{"range": object{"created_at": times}})
	}
	body := object{"size": limit + 1, "track_total_hits": false, "_source": false, "version": true}
	index, options := s.posts, "?allow_partial_search_results=false"
	through := min(covered, q.ThroughSeq)
	if cid == "" {
		body["sort"] = []object{{"created_at": "desc"}, {"id": "desc"}}
		body["docvalue_fields"] = []string{"id", "created_at"}
		if q.BeforeTime > 0 {
			body["search_after"] = []any{q.BeforeTime, q.BeforeId}
		}
	} else {
		index, options = s.messages, options+"&routing="+url.QueryEscape(cid)
		if q.BeforeSeq > 0 {
			through = min(through, q.BeforeSeq-1)
		}
		filters = append(filters, object{"term": object{"cid": cid}}, object{"range": object{"seq": object{"lte": through}}})
		body["sort"] = []object{{"seq": "desc"}}
		body["docvalue_fields"] = []string{"id", "created_at", "seq"}
	}
	body["query"] = object{"bool": object{"filter": filters}}
	var response struct {
		TimedOut *bool                                   `json:"timed_out"`
		Shards   struct{ Total, Successful, Failed int } `json:"_shards"`
		Hits     struct {
			Hits []struct {
				metadata
				Fields struct {
					ID        []string `json:"id"`
					CreatedAt []int64  `json:"created_at"`
					Seq       []int64  `json:"seq"`
				} `json:"fields"`
			} `json:"hits"`
		} `json:"hits"`
	}
	_, err := s.request(ctx, http.MethodPost, "/"+alias(index, generation)+"/_search"+options, body, &response)
	shards, hits := response.Shards, response.Hits.Hits
	if err != nil || response.TimedOut == nil || *response.TimedOut || shards.Total <= 0 ||
		shards.Successful != shards.Total || shards.Failed != 0 || hits == nil || len(hits) > limit+1 {
		return nil, p.Unavailable
	}
	out := &searchpb.Hits{IndexedThrough: covered, HasMore: len(hits) > limit}
	at, id := q.BeforeTime, q.BeforeId
	for i, hit := range hits {
		f := hit.Fields
		if len(f.ID) != 1 || !p.ValidID(f.ID[0]) || len(f.CreatedAt) != 1 || f.CreatedAt[0] < 1 ||
			f.CreatedAt[0] < q.FromTime || q.ToTime > 0 && f.CreatedAt[0] > q.ToTime ||
			hit.ID != s.document(cid, f.ID[0]).ID || hit.Index != index || hit.Version < 1 {
			return nil, p.Unavailable
		}
		h := &searchpb.Hit{Id: f.ID[0], CreatedAt: f.CreatedAt[0], Version: hit.Version}
		if cid != "" {
			if len(f.Seq) != 1 || f.Seq[0] < 1 || f.Seq[0] > through || f.Seq[0] > h.Version {
				return nil, p.Unavailable
			}
			h.Seq, through = f.Seq[0], f.Seq[0]-1
		} else {
			if at != 0 && (h.CreatedAt > at || h.CreatedAt == at && h.Id >= id) {
				return nil, p.Unavailable
			}
			at, id = h.CreatedAt, h.Id
		}
		if i < limit {
			out.Hits = append(out.Hits, h)
		}
	}
	return out, nil
}
