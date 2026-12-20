package vector

import (
	"context"
	"encoding/hex"
	"net/http"
	"strings"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
)

type scope struct {
	Owner string `json:"owner"`
	Epoch int64  `json:"epoch"`
}

func owner(uid string, epoch int64) scope {
	return scope{Owner: p.Hash([]byte("assistant:personal:" + uid)), Epoch: epoch}
}

type point struct {
	ID      string  `json:"id"`
	Score   float64 `json:"score"`
	Payload scope   `json:"payload"`
}

// Qdrant accepts compact UUIDs but returns canonical hyphenated IDs.
func (v point) key() string {
	id := strings.ReplaceAll(v.ID, "-", "")
	if _, err := hex.DecodeString(id); err != nil || len(id) != 32 {
		return ""
	}
	return id
}

// Query always binds both trusted filters and also checks every returned
// payload. The caller still has to resolve immutable IDs against MySQL.
func (c *Client) Query(ctx context.Context, uid string, epoch int64, text string) (map[string]float64, error) {
	if !p.ValidID(uid) || epoch <= 0 || !p.ValidText(text, 4096) {
		return nil, p.Invalid
	}
	key := owner(uid, epoch)
	vector, err := c.encode(ctx, queryPrefix+text)
	if err != nil {
		return nil, err
	}
	var out struct {
		Points []point `json:"points"`
	}
	fields := []p.Fields{
		{"key": "owner", "match": p.Fields{"value": key.Owner}},
		{"key": "epoch", "match": p.Fields{"value": epoch}},
	}
	in := p.Fields{"query": vector, "limit": 32, "with_payload": true, "with_vector": false, "filter": p.Fields{"must": fields}}
	err = c.call(ctx, http.MethodPost, c.collection+"/points/query", in, &out)
	if err != nil {
		return nil, err
	}
	if out.Points == nil || len(out.Points) > 32 {
		return nil, p.Unavailable
	}
	scores := make(map[string]float64, len(out.Points))
	for _, hit := range out.Points {
		k := hit.key()
		if hit.Payload != key || k == "" {
			return nil, p.Forbidden
		}
		scores[k] = min(1, max(-1, hit.Score))
	}
	return scores, nil
}

// Only the worker can administer the collection. The online handler can
// operate with a read-only key and without a reachable index.
func (c *Client) Ensure(ctx context.Context) error {
	var schema struct {
		Config struct {
			Params struct {
				Vectors struct {
					Size     int
					Distance string
				}
			}
		}
	}
	err := c.call(ctx, http.MethodGet, c.collection, nil, &schema)
	if err == p.Missing {
		err = c.call(ctx, http.MethodPut, c.collection, p.Fields{"vectors": p.Fields{"size": dimensions, "distance": "Cosine"}}, nil)
		if err == nil || err == p.Conflict {
			err = c.call(ctx, http.MethodGet, c.collection, nil, &schema)
		}
	}
	if err != nil {
		return err
	}
	if schema.Config.Params.Vectors.Size != dimensions || schema.Config.Params.Vectors.Distance != "Cosine" {
		return p.Conflict
	}
	for _, index := range []p.Fields{
		{"field_name": "owner", "field_schema": p.Fields{"type": "keyword", "is_tenant": true}},
		{"field_name": "epoch", "field_schema": "integer"},
	} {
		if err := c.apply(ctx, http.MethodPut, "/index", index); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) exists(ctx context.Context, f memory.Fact) (bool, error) {
	var v point
	err := c.call(ctx, http.MethodGet, c.collection+"/points/"+f.ID, nil, &v)
	if err == p.Missing {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return v.key() == f.ID && v.Payload == owner(f.UID, f.Epoch), nil
}

// A queued (acknowledged) mutation is insufficient to retire a deletion.
func (c *Client) apply(ctx context.Context, method, path string, input any) error {
	var op struct{ Status string }
	if err := c.call(ctx, method, c.collection+path+"?wait=true", input, &op); err != nil {
		return err
	}
	if op.Status != "completed" {
		return p.Unavailable
	}
	return nil
}

func (c *Client) put(ctx context.Context, f memory.Fact, values []float32) error {
	row := p.Fields{"id": f.ID, "payload": owner(f.UID, f.Epoch), "vector": values}
	return c.apply(ctx, http.MethodPut, "/points", p.Fields{"points": []p.Fields{row}})
}

func (c *Client) erase(ctx context.Context, id string) error {
	return c.apply(ctx, http.MethodPost, "/points/delete", p.Fields{"points": []string{id}})
}
