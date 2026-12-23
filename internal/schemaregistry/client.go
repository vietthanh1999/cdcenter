// Package schemaregistry resolves pinned Avro writers through the read-only
// portion of the Confluent-compatible HTTP API.
package schemaregistry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hamba/avro/v2"
	"golang.org/x/sync/singleflight"
)

var (
	ErrMissing   = errors.New("schema registry: writer not found")
	ErrDenied    = errors.New("schema registry: access denied")
	ErrTransient = errors.New("schema registry: temporary lookup failure")
	ErrInvalid   = errors.New("schema registry: invalid mapping or writer")
)

type Revision struct {
	Subject string
	Version int
}

type Writer struct {
	ID     uint32
	Schema avro.Schema
}

// Client owns the cache and in-flight lookups for exactly one connector.
type Client struct {
	endpoint   string
	httpClient *http.Client
	mu         sync.Mutex
	cache      map[Revision]Writer
	fifo       []Revision
	pending    singleflight.Group
}

const cacheLimit = 128

func ValidateEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		return errors.New("serialization.schema_registry.url: expected an HTTP(S) base URL")
	}
	return nil
}

func OpenRegistry(endpoint string) (*Client, error) {
	if err := ValidateEndpoint(endpoint); err != nil {
		return nil, err
	}
	return &Client{
		endpoint: strings.TrimRight(endpoint, "/"),
		httpClient: &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		cache: make(map[Revision]Writer),
	}, nil
}

func (c *Client) loadWriter(revision Revision) (Writer, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	writer, ok := c.cache[revision]
	return writer, ok
}

// ResolveWriter shares misses while each caller can stop waiting independently.
// The underlying HTTP timeout bounds work even if every caller cancels.
func (c *Client) ResolveWriter(ctx context.Context, revision Revision) (Writer, error) {
	if err := ctx.Err(); err != nil {
		return Writer{}, err
	}
	if strings.TrimSpace(revision.Subject) == "" || revision.Subject == "." || revision.Subject == ".." || revision.Version <= 0 {
		return Writer{}, ErrInvalid
	}
	if w, ok := c.loadWriter(revision); ok {
		return w, nil
	}
	path := "/subjects/" + url.PathEscape(revision.Subject) + "/versions/" + strconv.Itoa(revision.Version)
	result := c.pending.DoChan(path, func() (any, error) {
		if w, ok := c.loadWriter(revision); ok {
			return w, nil
		}
		w, err := c.fetchWriter(path, revision)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if len(c.fifo) == cacheLimit {
			delete(c.cache, c.fifo[0])
			c.fifo = c.fifo[1:]
		}
		c.fifo = append(c.fifo, revision)
		c.cache[revision] = w
		return w, nil
	})
	select {
	case <-ctx.Done():
		return Writer{}, ctx.Err()
	case r := <-result:
		if r.Err != nil {
			return Writer{}, r.Err
		}
		return r.Val.(Writer), nil
	}
}

func (c *Client) fetchWriter(path string, revision Revision) (Writer, error) {
	resp, err := c.httpClient.Get(c.endpoint + path)
	if err != nil {
		return Writer{}, ErrTransient
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return Writer{}, ErrMissing
	case resp.StatusCode == 401 || resp.StatusCode == 403:
		return Writer{}, ErrDenied
	case resp.StatusCode == 408 || resp.StatusCode == 429 || resp.StatusCode >= 500:
		return Writer{}, ErrTransient
	case resp.StatusCode != 200:
		return Writer{}, ErrInvalid
	}
	var body struct {
		ID         uint32
		Subject    string
		Version    int
		Schema     string
		SchemaType string
	}
	const maxBytes = 1 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return Writer{}, ErrTransient
	}
	if len(data) > maxBytes || json.Unmarshal(data, &body) != nil || body.ID == 0 ||
		body.Subject != revision.Subject || body.Version != revision.Version || (body.SchemaType != "" && body.SchemaType != "AVRO") {
		return Writer{}, ErrInvalid
	}
	schema, err := avro.ParseWithCache(body.Schema, "", &avro.SchemaCache{})
	if err != nil || schema.Type() != avro.Record {
		return Writer{}, fmt.Errorf("%w: expected an Avro record", ErrInvalid)
	}
	return Writer{ID: body.ID, Schema: schema}, nil
}
