package repository

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	userAgent        = "news-search/1.0"
	slotPollInterval = 100 * time.Millisecond
	slotWait         = 10 * time.Second
	requestTimeout   = 10 * time.Second
)

// HostReserver grants the request slots of the hosts.
type HostReserver interface {
	ReserveHost(ctx context.Context, host string) (bool, error)
}

type operationKey struct{}

// politeTransport waits for the slot of the host before each request, redirects included.
type politeTransport struct {
	hosts HostReserver
	next  http.RoundTripper
}

func (p *politeTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if err := p.waitSlot(request.Context(), strings.ToLower(request.URL.Hostname())); err != nil {
		return nil, err
	}

	// The timeout starts once the slot is taken: the wait must not eat into it.
	ctx, cancel := context.WithTimeout(request.Context(), requestTimeout)
	request = request.Clone(ctx)
	request.Header.Set("User-Agent", userAgent)

	start := time.Now()
	response, err := p.next.RoundTrip(request)
	if err != nil {
		observeWeb(ctx, start, response, err)
		cancel()
		return nil, err
	}
	response.Body = &trackedBody{ReadCloser: response.Body, done: func(readErr error) {
		observeWeb(ctx, start, response, readErr)
		cancel()
	}}
	return response, nil
}

func (p *politeTransport) waitSlot(ctx context.Context, host string) error {
	ctx, cancel := context.WithTimeout(ctx, slotWait)
	defer cancel()

	ticker := time.NewTicker(slotPollInterval)
	defer ticker.Stop()
	for {
		reserved, err := p.hosts.ReserveHost(ctx, host)
		if err != nil {
			return err
		}
		if reserved {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for a request slot on %s: %w", host, ctx.Err())
		case <-ticker.C:
		}
	}
}

// trackedBody ends a request once its body is closed: the response time covers the download.
type trackedBody struct {
	io.ReadCloser
	readErr error
	done    func(readErr error)
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		b.readErr = err
	}
	return n, err
}

func (b *trackedBody) Close() error {
	defer b.done(b.readErr)
	return b.ReadCloser.Close()
}
