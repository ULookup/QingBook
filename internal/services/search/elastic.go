// Package search maintains a disposable text index. Only the owning services
// can decide visibility and return content to a user.
package search

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	p "qingbook/internal/platform"
	searchpb "qingbook/internal/services/search/proto"
)

type Config struct {
	URL, Username, Password, Prefix string
}

type Service struct {
	searchpb.UnimplementedSearchServer
	cfg             Config
	client          *http.Client
	posts, messages string
	generations     atomic.Value // immutable map[index]generation, installed by Ensure
}

var (
	prefixPattern     = regexp.MustCompile("^[a-z0-9][a-z0-9_-]{0,63}$")
	generationPattern = regexp.MustCompile("^[a-f0-9]{32}$")
)

// A recreate under the same physical name gets a new alias. In-flight
// operations bound to the old generation then fail instead of publishing
// an old checkpoint into an empty index.
func alias(index, generation string) string { return index + "-writer-" + generation }

func New(cfg Config) (*Service, error) {
	if cfg.Prefix == "" {
		cfg.Prefix = "qingbook"
	}
	u, err := url.Parse(cfg.URL)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" ||
		u.User != nil || strings.ContainsAny(cfg.URL, "?#") || !prefixPattern.MatchString(cfg.Prefix) ||
		(cfg.Username == "") != (cfg.Password == "") || strings.Contains(cfg.Username, ":") {
		return nil, p.Invalid
	}
	cfg.URL = strings.TrimRight(cfg.URL, "/")
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.MaxIdleConnsPerHost = 16
	transport.MaxResponseHeaderBytes = 64 << 10
	return &Service{
		cfg: cfg, posts: cfg.Prefix + "-posts-v1", messages: cfg.Prefix + "-messages-v1",
		client: &http.Client{Transport: transport, Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}, nil
}

func (s *Service) Close() { s.client.CloseIdleConnections() }

type object = map[string]any

// Neither raw HTTP errors nor response bodies may cross this boundary. Bulk
// failures can contain the offending document and query errors can echo text.
func (s *Service) request(ctx context.Context, method, path string, body, result any) (int, error) {
	contentType := "application/json"
	data, bulk := body.([]byte)
	if bulk {
		contentType = "application/x-ndjson"
	} else if body != nil {
		var err error
		if data, err = json.Marshal(body); err != nil {
			return 0, p.Unavailable
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, s.cfg.URL+path, bytes.NewReader(data))
	if err != nil {
		return 0, p.Unavailable
	}
	req.Header.Set("Content-Type", contentType)
	if s.cfg.Username != "" {
		req.SetBasicAuth(s.cfg.Username, s.cfg.Password)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, p.Unavailable
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, p.Unavailable
	}
	const maxResponse = 2 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil || len(raw) > maxResponse || json.Unmarshal(raw, result) != nil {
		return resp.StatusCode, p.Unavailable
	}
	return resp.StatusCode, nil
}

// The ngram tokenizer emits consecutive positions. A phrase of overlapping
// bigrams is an exact substring, including spaces, punctuation and case.
// Single Unicode code points use the unigram subfield.
func schema(name string, messages bool) object {
	generation := p.Random(16)
	stored := object{"type": "keyword", "index": false, "doc_values": false, "store": true}
	props := object{
		"active": object{"type": "boolean"}, "id": object{"type": "keyword"},
		"created_at":  object{"type": "long"},
		"fingerprint": stored, "generation": stored,
		"text": object{"type": "text", "analyzer": "pairs", "norms": false, "fields": object{
			"single": object{"type": "text", "analyzer": "singles", "index_options": "docs", "norms": false},
		}},
	}
	mapping := object{"dynamic": "strict", "_source": object{"enabled": false}, "properties": props,
		"_meta": object{"qingbook_schema": name, "generation": generation}}
	if messages {
		mapping["_routing"] = object{"required": true}
		props["cid"] = object{"type": "keyword"}
		props["seq"] = object{"type": "long"}
	}
	return object{"aliases": object{alias(name, generation): object{"is_write_index": true}}, "mappings": mapping, "settings": object{
		"auto_expand_replicas": "0-1",
		"analysis": object{
			"tokenizer": object{
				"single": object{"type": "ngram", "min_gram": 1, "max_gram": 1},
				"pair":   object{"type": "ngram", "min_gram": 2, "max_gram": 2},
			},
			"analyzer": object{
				"singles": object{"type": "custom", "tokenizer": "single"},
				"pairs":   object{"type": "custom", "tokenizer": "pair"},
			},
		},
	}}
}

// Ensure is for the writer process only. A concurrent creator may win the
// PUT. Reject accidental dynamic mappings instead of serving wrong results.
func (s *Service) Ensure(ctx context.Context) error {
	generations := map[string]string{}
	for _, name := range []string{s.posts, s.messages} {
		var out map[string]struct {
			Aliases map[string]struct {
				Write bool `json:"is_write_index"`
			} `json:"aliases"`
			Mappings struct {
				Dynamic string `json:"dynamic"`
				Source  struct {
					Enabled *bool `json:"enabled"`
				} `json:"_source"`
				Routing struct {
					Required bool `json:"required"`
				} `json:"_routing"`
				Meta struct {
					Schema     string `json:"qingbook_schema"`
					Generation string `json:"generation"`
				} `json:"_meta"`
			} `json:"mappings"`
		}
		path := "/" + name + "?filter_path=*.mappings,*.aliases"
		code, err := s.request(ctx, http.MethodGet, path, nil, &out)
		if code == http.StatusNotFound {
			_, _ = s.request(ctx, http.MethodPut, "/"+name, schema(name, name == s.messages), new(object))
			_, err = s.request(ctx, http.MethodGet, path, nil, &out)
		}
		m := out[name].Mappings
		meta := m.Meta
		if err != nil || meta.Schema != name || !generationPattern.MatchString(meta.Generation) ||
			!out[name].Aliases[alias(name, meta.Generation)].Write || m.Dynamic != "strict" ||
			m.Source.Enabled == nil || *m.Source.Enabled || m.Routing.Required != (name == s.messages) {
			s.generations.Store(map[string]string{})
			return p.Unavailable
		}
		generations[name] = meta.Generation
	}
	s.generations.Store(generations)
	return nil
}
