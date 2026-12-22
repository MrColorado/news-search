package repository

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/temoto/robotstxt"

	"github.com/MrColorado/news-search/domain"
)

const (
	robotsAgent = "news-search"
	robotsTTL   = time.Hour

	operationRobots = "robots"
)

type robotsEntry struct {
	rules   *robotstxt.RobotsData // nil allows everything
	expires time.Time
}

type robotsCache struct {
	mu      sync.Mutex
	entries map[string]robotsEntry // by scheme and host
}

// allowed returns domain.ErrRefused when robots.txt disallows the URL.
func (w *Web) allowed(ctx context.Context, target *url.URL) error {
	origin := target.Scheme + "://" + target.Host

	w.robots.mu.Lock()
	entry, cached := w.robots.entries[origin]
	w.robots.mu.Unlock()

	if !cached || time.Now().After(entry.expires) {
		rules, err := w.fetchRobots(ctx, origin)
		if err != nil {
			return fmt.Errorf("robots.txt of %s: %w", origin, err)
		}
		entry = robotsEntry{rules: rules, expires: time.Now().Add(robotsTTL)}
		w.robots.mu.Lock()
		w.robots.entries[origin] = entry
		w.robots.mu.Unlock()
	}

	if entry.rules != nil && !entry.rules.TestAgent(target.RequestURI(), robotsAgent) {
		return fmt.Errorf("%w: %s is disallowed by robots.txt", domain.ErrRefused, target)
	}
	return nil
}

func (w *Web) fetchRobots(ctx context.Context, origin string) (*robotstxt.RobotsData, error) {
	response, err := w.get(context.WithValue(ctx, operationKey{}, operationRobots), origin+"/robots.txt", nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }() // the body has been read by then

	switch err := statusError(response.StatusCode); {
	case errors.Is(err, domain.ErrPermanent):
		return nil, nil // no rules to follow
	case err != nil:
		return nil, err
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxResponseSize))
	if err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}
	rules, err := robotstxt.FromBytes(accessRules(body))
	if err != nil {
		return nil, nil // unreadable rules forbid nothing
	}
	return rules, nil
}

// accessRules keeps the lines that grant or deny access. The parser rejects a whole file for
// one line it cannot read, such as a rule before any agent or a bad Crawl-delay.
func accessRules(body []byte) []byte {
	var kept bytes.Buffer
	grouped := false
	for line := range bytes.Lines(bytes.TrimPrefix(body, []byte("\ufeff"))) {
		key, _, _ := bytes.Cut(line, []byte(":"))
		switch strings.ToLower(string(bytes.TrimSpace(key))) {
		case "user-agent", "useragent":
			grouped = true
		case "allow", "disallow":
			if !grouped {
				continue
			}
		default:
			continue
		}
		kept.Write(bytes.TrimRight(line, "\r\n"))
		kept.WriteByte('\n')
	}
	return kept.Bytes()
}
