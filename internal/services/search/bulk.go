package search

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strconv"

	p "qingbook/internal/platform"
)

type ref struct {
	Index   string `json:"_index"`
	ID      string `json:"_id"`
	Routing string `json:"routing,omitempty"`
}

func (s *Service) ready() ref {
	return ref{Index: s.posts, ID: "state/ready"}
}

func (s *Service) checkpoint(cid string) ref {
	return ref{Index: s.messages, ID: "through/" + cid, Routing: cid}
}

func (s *Service) document(cid, id string) ref {
	if cid == "" {
		return ref{Index: s.posts, ID: id}
	}
	// IDs never contain slashes. Routing alone does not isolate conversations
	// that hash to the same shard.
	return ref{Index: s.messages, ID: "message/" + cid + "/" + id, Routing: cid}
}

type content struct {
	Generation string `json:"generation,omitempty"`
	Active     bool   `json:"active"`
	ID         string `json:"id,omitempty"`
	CID        string `json:"cid,omitempty"`
	Text       string `json:"text,omitempty"`
	CreatedAt  int64  `json:"created_at,omitempty"`
	Seq        int64  `json:"seq,omitempty"`
}

func (c content) fingerprint() string {
	data, _ := json.Marshal(c)
	return p.Hash(data)
}

type write struct {
	ref
	version int64
	body    content
}

type metadata struct {
	Index   string `json:"_index"`
	ID      string `json:"_id"`
	Version int64  `json:"_version"`
}

type state struct {
	metadata
	Found  *bool           `json:"found"`
	Error  json.RawMessage `json:"error"`
	Fields struct {
		Fingerprint []string `json:"fingerprint"`
		Generation  []string `json:"generation"`
	} `json:"fields"`
}

func (v state) matches(c content) bool {
	return len(v.Fields.Fingerprint) == 1 && v.Fields.Fingerprint[0] == c.fingerprint()
}

// Realtime is safe for checkpoints: we publish one only after its documents
// became searchable. For replay conflicts verify the refreshed view instead.
func (s *Service) versions(ctx context.Context, refs []ref, realtime bool) ([]state, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	var out struct {
		Docs []state `json:"docs"`
	}
	_, err := s.request(ctx, http.MethodPost, "/_mget?_source=false&stored_fields=fingerprint,generation&realtime="+strconv.FormatBool(realtime),
		object{"docs": refs}, &out)
	if err != nil || len(out.Docs) != len(refs) {
		return nil, p.Unavailable
	}
	for i, doc := range out.Docs {
		if len(doc.Error) > 0 || doc.Found == nil || doc.Index != refs[i].Index || doc.ID != refs[i].ID || doc.Version < 0 || *doc.Found != (doc.Version > 0) {
			return nil, p.Unavailable
		}
		if *doc.Found && (len(doc.Fields.Fingerprint) != 1 || len(doc.Fields.Fingerprint[0]) != 64) {
			return nil, p.Unavailable
		}
		if realtime && *doc.Found {
			g := doc.Fields.Generation
			if len(g) != 1 || !generationPattern.MatchString(g[0]) || !doc.matches(content{Generation: g[0]}) {
				return nil, p.Unavailable
			}
		}
	}
	return out.Docs, nil
}

// Compare against visible versions during repairs. A matching version
// with a different payload means the source violated its version contract.
// It cannot safely be acknowledged or replaced with that same version.
func (s *Service) missing(ctx context.Context, writes []write, checkpoint bool) ([]write, error) {
	refs := make([]ref, len(writes))
	for i, w := range writes {
		refs[i] = w.ref
	}
	versions, err := s.versions(ctx, refs, checkpoint)
	if err != nil {
		return nil, err
	}
	var missing []write
	for i, v := range versions {
		w := writes[i]
		switch {
		case v.Version < w.version:
			missing = append(missing, w)
		case v.Version == w.version:
			if !v.matches(w.body) {
				return nil, p.Unavailable
			}
		}
	}
	return missing, nil
}

// "index" fully replaces the document, including on deletion. A permanent,
// text-free tombstone fences delayed writes even after ES delete GC runs.
func (b *pending) bulk(ctx context.Context, writes []write, checkpoint bool) error {
	if len(writes) == 0 {
		return nil
	}
	var data bytes.Buffer
	enc := json.NewEncoder(&data)
	for _, w := range writes {
		action := struct {
			ref
			Version     int64  `json:"version"`
			VersionType string `json:"version_type"`
		}{w.ref, w.version, "external"}
		// A removed index must not be silently recreated with dynamic
		// mappings and the default _source retention.
		action.Index = alias(w.Index, b.generations[w.Index])
		body := struct {
			content
			Fingerprint string `json:"fingerprint"`
		}{w.body, w.body.fingerprint()}
		if enc.Encode(object{"index": action}) != nil || enc.Encode(body) != nil {
			return p.Unavailable
		}
	}
	var response struct {
		Errors *bool `json:"errors"`
		Items  []struct {
			Index struct {
				metadata
				Status int `json:"status"`
				Shards struct {
					Failed *int `json:"failed"`
				} `json:"_shards"`
				Error *struct {
					Type string `json:"type"`
				} `json:"error"`
			} `json:"index"`
		} `json:"items"`
	}
	path := "/_bulk?require_alias=true&filter_path=errors,items.index._index,items.index._id,items.index._version,items.index.status,items.index._shards.failed,items.index.error.type"
	if !checkpoint {
		path += "&refresh=wait_for"
	}
	_, err := b.request(ctx, http.MethodPost, path, data.Bytes(), &response)
	if err != nil || response.Errors == nil || len(response.Items) != len(writes) {
		return p.Unavailable
	}
	var conflicts []write
	for i, item := range response.Items {
		r, w := item.Index, writes[i]
		if r.Index != w.Index || r.ID != w.ID {
			return p.Unavailable
		}
		if r.Status == http.StatusConflict && r.Error != nil && r.Error.Type == "version_conflict_engine_exception" {
			conflicts = append(conflicts, w)
			continue
		}
		if r.Status != http.StatusOK && r.Status != http.StatusCreated || r.Error != nil ||
			r.Version != w.version || r.Shards.Failed == nil || *r.Shards.Failed != 0 {
			return p.Unavailable
		}
	}
	if *response.Errors != (len(conflicts) != 0) {
		return p.Unavailable
	}
	// A previous request may have timed out before refresh. A 409 alone
	// cannot prove the document is searchable yet.
	if missing, err := b.missing(ctx, conflicts, checkpoint); err != nil || len(missing) != 0 {
		return p.Unavailable
	}
	p.Add("search_version_conflicts", len(conflicts))
	if checkpoint {
		p.Add("search_checkpoints", len(writes)-len(conflicts))
	} else {
		p.Add("search_indexed", len(writes)-len(conflicts))
	}
	return nil
}
