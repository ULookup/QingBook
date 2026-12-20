// Package vector implements the optional internal BGE encoder and a dedicated
// Qdrant index. It never reads conversations, calls the chat model, or returns
// plaintext from the vector store.
package vector

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	p "qingbook/internal/platform"
)

const (
	dimensions        = 512
	queryPrefix       = "为这个句子生成表示以用于检索相关文章："
	defaultCollection = "qingbook_bge_zh_v15"
)

type Config struct {
	QdrantURL, QdrantKey, EncoderURL, EncoderKey, Collection string
}

var collectionName = regexp.MustCompile("^[A-Za-z0-9_][A-Za-z0-9_-]{0,62}$")

func endpoint(value string) bool {
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if u.Port() != "" {
		port, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || port == 0 {
			return false
		}
	}
	ip, err := netip.ParseAddr(u.Hostname())
	return err != nil || ip.Zone() == "" && (ip.Unmap().IsPrivate() || ip.Unmap().IsLoopback())
}

func credential(value string) bool {
	return len(value) >= 16 && len(value) <= 512 && strings.IndexFunc(value, func(r rune) bool { return r < '!' || r > '~' }) < 0
}

func (c Config) Enabled() bool { return c.QdrantURL != "" }

func (c Config) Validate() error {
	if c == (Config{}) {
		return nil
	}
	if !endpoint(c.QdrantURL) || !endpoint(c.EncoderURL) || !credential(c.EncoderKey) || !credential(c.QdrantKey) ||
		c.EncoderKey == c.QdrantKey || c.Collection != "" && !collectionName.MatchString(c.Collection) {
		return errors.New("invalid private encoder or Qdrant endpoints, distinct credentials or collection")
	}
	return nil
}

type Client struct {
	http       *http.Client
	config     Config
	collection string
}

func New(c Config) (*Client, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if !c.Enabled() {
		return nil, nil
	}
	if c.Collection == "" {
		c.Collection = defaultCollection
	}
	// Never forward either internal credential through a proxy, redirect,
	// metadata address or a DNS answer pointing outside the private network.
	dial := net.Dialer{Timeout: 2 * time.Second, Control: func(_, address string, _ syscall.RawConn) error {
		addr, err := netip.ParseAddrPort(address)
		ip := addr.Addr().Unmap()
		if err != nil || !ip.IsPrivate() && !ip.IsLoopback() {
			return p.Forbidden
		}
		return nil
	}}
	tr := &http.Transport{DialContext: dial.DialContext, MaxIdleConns: 12, MaxIdleConnsPerHost: 6,
		IdleConnTimeout: 60 * time.Second, MaxResponseHeaderBytes: 32 << 10, TLSHandshakeTimeout: 3 * time.Second,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
	httpClient := &http.Client{Transport: tr, Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Client{config: c, http: httpClient, collection: "/collections/" + c.Collection}, nil
}

func (c *Client) Close() { c.http.CloseIdleConnections() }

func (c *Client) call(ctx context.Context, method, path string, input, output any) error {
	var body []byte
	var err error
	if input != nil {
		body, err = json.Marshal(input)
		if err != nil {
			return p.Invalid
		}
	}
	base := c.config.QdrantURL
	if path == "/embed" {
		base = c.config.EncoderURL
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(base, "/")+path, bytes.NewReader(body))
	if err != nil {
		return p.Invalid
	}
	req.Header.Set("Content-Type", "application/json")
	if path == "/embed" {
		req.Header.Set("Authorization", "Bearer "+c.config.EncoderKey)
	} else {
		req.Header.Set("api-key", c.config.QdrantKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return p.Unavailable
	}
	defer func() { _ = resp.Body.Close() }()
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(data) > limit {
		return p.Unavailable
	}
	switch resp.StatusCode {
	case http.StatusNotFound:
		return p.Missing
	case http.StatusConflict:
		return p.Conflict
	case http.StatusOK:
	default:
		return p.Unavailable
	}
	if path == "/embed" {
		// encoding/json silently decodes null into a float's zero value.
		if bytes.Contains(data, []byte("null")) || json.Unmarshal(data, output) != nil {
			return p.Unavailable
		}
		return nil
	}
	var envelope struct {
		Status string          `json:"status"`
		Result json.RawMessage `json:"result"`
	}
	if json.Unmarshal(data, &envelope) != nil || envelope.Status != "ok" || len(envelope.Result) == 0 || string(envelope.Result) == "null" {
		return p.Unavailable
	}
	if output != nil && json.Unmarshal(envelope.Result, output) != nil {
		return p.Unavailable
	}
	return nil
}

func (c *Client) encode(ctx context.Context, text string) ([]float32, error) {
	var out [][]float32
	err := c.call(ctx, http.MethodPost, "/embed", p.Fields{"inputs": []string{text}, "normalize": true}, &out)
	if err != nil || len(out) != 1 || len(out[0]) != dimensions {
		return nil, p.Unavailable
	}
	var norm float64
	for _, x := range out[0] {
		norm += float64(x) * float64(x)
	}
	if norm == 0 || math.IsInf(norm, 0) || math.IsNaN(norm) {
		return nil, p.Unavailable
	}
	return out[0], nil
}
