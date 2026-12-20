package vector

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
)

const (
	testCollection = "/collections/test_bge"
	testEncoderKey = "private-test-encoder-key"
	testQdrantKey  = "private-test-qdrant-key"
	completed      = `{"status":"ok","result":{"operation_id":3,"status":"completed"}}`
	schema         = `{"status":"ok","result":{"config":{"params":{"vectors":{"size":512,"distance":"Cosine"}}}}}`
)

func vectorClient(t *testing.T, encoder, qdrant http.HandlerFunc) *Client {
	t.Helper()
	serve := func(next http.HandlerFunc, auth, apiKey string) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != auth || r.Header.Get("api-key") != apiKey ||
				r.Header.Get("Content-Type") != "application/json" {
				t.Error("missing or mixed private-service credentials or content type")
			}
			if next == nil {
				t.Error("unexpected private-service request")
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			next(w, r)
		}))
		t.Cleanup(srv.Close)
		return srv.URL + "/"
	}
	c, err := New(Config{
		EncoderURL: serve(encoder, "Bearer "+testEncoderKey, ""), EncoderKey: testEncoderKey,
		QdrantURL: serve(qdrant, "", testQdrantKey), QdrantKey: testQdrantKey,
		Collection: "test_bge",
	})
	checkError(t, err)
	t.Cleanup(c.Close)
	return c
}

func testEmbedding() []float32 {
	v := make([]float32, 512)
	v[0], v[511] = 0.6, -0.8
	return v
}

// Compare the entire body so that adding any raw user data fails the test.
// Never print the request, vectors or credentials on assertion failures.
func expectVectorRequest(t *testing.T, r *http.Request, method, path string, expected any) {
	t.Helper()
	var got, want any
	data, err := json.Marshal(expected)
	body, readErr := io.ReadAll(r.Body)
	if r.Method != method || r.URL.RequestURI() != path || err != nil || readErr != nil ||
		json.Unmarshal(data, &want) != nil || json.Unmarshal(body, &got) != nil || !reflect.DeepEqual(want, got) {
		t.Errorf("unexpected request to %s %s", method, path)
	}
}

func TestVectorConfiguration(t *testing.T) {
	if c, err := New(Config{}); c != nil || err != nil {
		t.Fatal("empty configuration must disable the vector client")
	}
	valid := Config{QdrantURL: "https://127.0.0.1:6333", QdrantKey: testQdrantKey, EncoderURL: "http://127.0.0.1:80", EncoderKey: testEncoderKey}
	checkError(t, valid.Validate())
	for _, change := range []func(*Config){
		func(c *Config) { c.EncoderURL = "" },
		func(c *Config) { c.EncoderURL += "/query?private=1" },
		func(c *Config) { c.QdrantURL = "https://user:password@127.0.0.1" },
		func(c *Config) { c.QdrantKey = testEncoderKey },
		func(c *Config) { c.EncoderKey += "\n" },
		func(c *Config) { c.Collection = "../other" },
	} {
		cfg := valid
		change(&cfg)
		if err := cfg.Validate(); err == nil || strings.Contains(err.Error(), testEncoderKey) || strings.Contains(err.Error(), testQdrantKey) {
			t.Fatal("invalid configuration was accepted or exposed credentials")
		}
	}
}

func TestVectorQueryAndWritePrivacy(t *testing.T) {
	const (
		uid      = "test-private-user"
		id       = "1234567812341234123412345678abcd"
		question = "今晚吃什么？"
	)
	key := p.Hash([]byte("assistant:personal:" + uid))
	f := memory.Fact{ID: id, UID: uid, Epoch: 7, Field: "food.avoid.spicy", Text: "我平时不吃辣"}
	var encoded, written atomic.Int32
	c := vectorClient(t, func(w http.ResponseWriter, r *http.Request) {
		text := "为这个句子生成表示以用于检索相关文章：" + question
		if encoded.Add(1) == 2 {
			text = f.Text
		}
		expectVectorRequest(t, r, "POST", "/embed", p.Fields{"inputs": []string{text}, "normalize": true})
		_ = json.NewEncoder(w).Encode([][]float32{testEmbedding()})
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case testCollection + "/points/query":
			expectVectorRequest(t, r, "POST", testCollection+"/points/query", p.Fields{
				"query": testEmbedding(), "limit": 32, "with_payload": true, "with_vector": false,
				"filter": p.Fields{"must": []p.Fields{
					{"key": "owner", "match": p.Fields{"value": key}},
					{"key": "epoch", "match": p.Fields{"value": 7}},
				}},
			})
			_, _ = io.WriteString(w, `{"status":"ok","result":{"points":[{"id":"12345678-1234-1234-1234-12345678abcd","score":0.875,"payload":{"owner":"`+key+`","epoch":7}}]}}`)
		case testCollection + "/points":
			expectVectorRequest(t, r, "PUT", testCollection+"/points?wait=true", p.Fields{
				"points": []p.Fields{{"id": id, "payload": p.Fields{"owner": key, "epoch": 7}, "vector": testEmbedding()}},
			})
			written.Add(1)
			_, _ = io.WriteString(w, completed)
		default:
			t.Error("unexpected private index path")
		}
	})
	scores, err := c.Query(t.Context(), uid, f.Epoch, question)
	checkError(t, err)
	if len(scores) != 1 || scores[id] != 0.875 {
		t.Fatal("missing canonical point")
	}
	v, err := c.encode(t.Context(), f.Text)
	checkError(t, err)
	checkError(t, c.put(t.Context(), f, v))
	if written.Load() != 1 || encoded.Load() != 2 {
		t.Fatal("unexpected request count")
	}
}

func TestVectorInvalidQueryNeverDisclosesText(t *testing.T) {
	c := vectorClient(t, nil, nil)
	for _, input := range []struct {
		uid   string
		epoch int64
		text  string
	}{
		{"", 1, "问题"}, {"u/v", 1, "问题"}, {"u", 0, "问题"}, {"u", -1, "问题"}, {"u", 1, " "}, {"u", 1, strings.Repeat("字", 4097)},
	} {
		if got, err := c.Query(t.Context(), input.uid, input.epoch, input.text); err != p.Invalid || got != nil {
			t.Fatal("accepted invalid query")
		}
	}
}

func TestVectorQueryRejectsUntrustedResponses(t *testing.T) {
	valid := point{ID: p.Random(16), Payload: owner("alice", 1), Score: .8}
	foreign, stale, badID := valid, valid, valid
	foreign.Payload = owner("bob", 1)
	stale.Payload.Epoch = 2
	badID.ID = strings.Repeat("x", 32)
	for _, tc := range []struct {
		name   string
		result any
		want   error
	}{
		{"foreign", p.Fields{"points": []point{valid, foreign}}, p.Forbidden},
		{"stale", p.Fields{"points": []point{valid, stale}}, p.Forbidden},
		{"bad ID", p.Fields{"points": []point{valid, badID}}, p.Forbidden},
		{"missing scope", p.Fields{"points": []point{{ID: valid.ID}}}, p.Forbidden},
		{"over limit", p.Fields{"points": make([]point, 33)}, p.Unavailable},
		{"missing points", p.Fields{}, p.Unavailable},
		{"null points", p.Fields{"points": nil}, p.Unavailable},
		{"wrong shape", p.Fields{"points": "x"}, p.Unavailable},
		{"empty", p.Fields{"points": []point{}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := vectorClient(t, func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode([][]float32{testEmbedding()})
			}, func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(p.Fields{"status": "ok", "result": tc.result})
			})
			got, err := c.Query(t.Context(), "alice", 1, "今晚吃什么？")
			if err != tc.want || len(got) != 0 || (err != nil && got != nil) {
				t.Fatalf("unexpected query result, got %d points and %v", len(got), err)
			}
		})
	}
}

func TestVectorInvalidEmbeddings(t *testing.T) {
	for name, response := range map[string]string{
		"truncated":       "[[1",
		"multiple":        "[[1],[2]]",
		"wrong dimension": "[[1,0]]",
		"non finite":      "[[1e500," + strings.Repeat("0,", 510) + "0]]",
		"null element":    "[[null," + strings.Repeat("0,", 510) + "1]]",
		"zero norm":       "[[" + strings.Repeat("0,", 511) + "0]]",
		"oversized":       strings.Repeat(" ", 1<<20) + "[[1," + strings.Repeat("0,", 510) + "0]]",
	} {
		t.Run(name, func(t *testing.T) {
			c := vectorClient(t, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, response)
			}, nil)
			if got, err := c.Query(t.Context(), "alice", 1, "今晚吃什么？"); err != p.Unavailable || got != nil {
				t.Fatal("accepted invalid embedding")
			}
		})
	}
}

func TestVectorPrivateRequestsDoNotFollowRedirects(t *testing.T) {
	sink := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("redirect forwarded a private request")
	}))
	defer sink.Close()
	redirect := func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, sink.URL, http.StatusTemporaryRedirect)
	}
	c := vectorClient(t, redirect, redirect)
	if _, err := c.encode(t.Context(), "不吃辣"); err != p.Unavailable {
		t.Fatal("unexpected encoder redirect result", err)
	}
	if err := c.erase(t.Context(), p.Random(16)); err != p.Unavailable {
		t.Fatal("unexpected index redirect result", err)
	}
}

func TestVectorEraseRequiresAcknowledgement(t *testing.T) {
	for name, status := range map[string]string{
		"error":       `{"status":"error","result":{"status":"completed"}}`,
		"missing":     `{"status":"ok"}`,
		"null":        `{"status":"ok","result":null}`,
		"truncated":   `{"status":"ok","result":`,
		"pending":     `{"status":"ok","result":{"status":"acknowledged"}}`,
		"unconfirmed": `{"status":"ok","result":{}}`,
	} {
		t.Run(name, func(t *testing.T) {
			c := vectorClient(t, nil, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, status)
			})
			if err := c.erase(t.Context(), p.Random(16)); err != p.Unavailable {
				t.Fatal("accepted invalid deletion acknowledgement", err)
			}
		})
	}
}

func TestVectorEnsureCollection(t *testing.T) {
	var requests atomic.Int32
	c := vectorClient(t, nil, func(w http.ResponseWriter, r *http.Request) {
		switch requests.Add(1) {
		case 1:
			if r.Method != "GET" || r.URL.RequestURI() != testCollection {
				t.Error("missing schema check")
			}
			w.WriteHeader(http.StatusNotFound)
		case 2:
			expectVectorRequest(t, r, "PUT", testCollection, p.Fields{"vectors": p.Fields{"size": 512, "distance": "Cosine"}})
			// Concurrent startup may have created the collection.
			w.WriteHeader(http.StatusConflict)
		case 3:
			if r.Method != "GET" || r.URL.RequestURI() != testCollection {
				t.Error("missing schema recheck")
			}
			_, _ = io.WriteString(w, schema)
		case 4:
			expectVectorRequest(t, r, "PUT", testCollection+"/index?wait=true", p.Fields{"field_name": "owner", "field_schema": p.Fields{"type": "keyword", "is_tenant": true}})
			_, _ = io.WriteString(w, completed)
		case 5:
			expectVectorRequest(t, r, "PUT", testCollection+"/index?wait=true", p.Fields{"field_name": "epoch", "field_schema": "integer"})
			_, _ = io.WriteString(w, completed)
		default:
			t.Error("unexpected index administration request")
		}
	})
	checkError(t, c.Ensure(t.Context()))
	if requests.Load() != 5 {
		t.Fatal("collection not checked and indexed")
	}
	for _, bad := range []string{strings.Replace(schema, "512", "768", 1), strings.Replace(schema, "Cosine", "Dot", 1)} {
		invalid := vectorClient(t, nil, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" {
				t.Error("updated incompatible collection")
			}
			_, _ = io.WriteString(w, bad)
		})
		if err := invalid.Ensure(t.Context()); err != p.Conflict {
			t.Fatal("accepted incompatible collection", err)
		}
	}
}
