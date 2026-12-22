package repository_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MrColorado/news-search/domain"
	"github.com/MrColorado/news-search/repository"
)

const (
	testETag         = `"v1"`
	testLastModified = "Tue, 22 Dec 2026 10:00:00 GMT"
)

type fakeHosts struct {
	mu       sync.Mutex
	busy     bool
	reserved []string
}

func (f *fakeHosts) ReserveHost(_ context.Context, host string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.busy {
		return false, nil
	}
	f.reserved = append(f.reserved, host)
	return true, nil
}

func anyAddress(netip.Addr) bool { return true }

// serve answers the paths of routes, and 404 elsewhere, robots.txt included.
func serve(t *testing.T, routes map[string]http.HandlerFunc) *httptest.Server {
	mux := http.NewServeMux()
	for path, handler := range routes {
		mux.HandleFunc(path, handler)
	}
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

func reply(status int, contentType string, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func TestFetchFeed(t *testing.T) {
	const rss = `<rss version="2.0"><channel><title>News</title>
<item><title>Titre</title><link>https://example.com/a</link>
<description>&lt;p&gt;Un &lt;b&gt;résumé&lt;/b&gt;.&lt;/p&gt;&lt;p&gt;Suite&lt;/p&gt;&lt;style&gt;p{}&lt;/style&gt;&lt;ul&gt;&lt;li&gt;et&lt;/li&gt;&lt;li&gt;fin&lt;/li&gt;&lt;/ul&gt;</description>
<pubDate>Tue, 22 Dec 2026 09:00:00 GMT</pubDate></item></channel></rss>`

	feed := func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "news-search/1.0", r.UserAgent())
		if r.Header.Get("If-None-Match") == testETag && r.Header.Get("If-Modified-Since") == testLastModified {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", testETag)
		w.Header().Set("Last-Modified", testLastModified)
		reply(http.StatusOK, "application/rss+xml", rss)(w, r)
	}

	tests := []struct {
		name       string
		handler    http.HandlerFunc
		validators domain.Validators
		wantErr    error
		transient  bool
	}{
		{name: "new content", handler: feed},
		{
			name:       "not modified",
			handler:    feed,
			validators: domain.Validators{ETag: testETag, LastModified: testLastModified},
			wantErr:    domain.ErrNotModified,
		},
		{name: "not found", handler: reply(http.StatusNotFound, "text/plain", ""), wantErr: domain.ErrPermanent},
		{name: "not a feed", handler: reply(http.StatusOK, "text/html", "<html></html>"), wantErr: domain.ErrPermanent},
		{name: "server error", handler: reply(http.StatusInternalServerError, "text/plain", ""), transient: true},
		{name: "too many requests", handler: reply(http.StatusTooManyRequests, "text/plain", ""), transient: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := serve(t, map[string]http.HandlerFunc{"/rss": tt.handler})
			web := repository.NewWeb(&fakeHosts{}, anyAddress)

			got, err := web.FetchFeed(t.Context(), server.URL+"/rss", tt.validators)

			switch {
			case tt.transient:
				require.Error(t, err)
				assert.NotErrorIs(t, err, domain.ErrPermanent)
			case tt.wantErr != nil:
				assert.ErrorIs(t, err, tt.wantErr)
			default:
				require.NoError(t, err)
				assert.Equal(t, domain.FetchedFeed{
					Items: []domain.FeedItem{{
						URL:         "https://example.com/a",
						Title:       "Titre",
						Summary:     "Un résumé. Suite et fin",
						PublishedAt: time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC),
					}},
					Validators: domain.Validators{ETag: testETag, LastModified: testLastModified},
				}, got)
			}
		})
	}

	assert.Contains(t, labelsOf(t, prometheus.DefaultGatherer, "test_web_response_time_seconds"),
		map[string]string{"operation": "feed", "result": "not_modified"})
}

func page(paragraph string) string {
	return "<html><head><title>Titre</title></head><body><nav><a href='/'>Accueil</a></nav><article>" +
		strings.Repeat("<p>"+paragraph+"</p>", 8) + "</article></body></html>"
}

func TestFetchPage(t *testing.T) {
	const sentence = "The council voted on Tuesday, after a long debate, to open the new library next spring."

	latin1 := page(strings.ReplaceAll("La médiathèque ouvrira au printemps, après un long débat au conseil.", "é", "\xe9"))
	latin1 = strings.ReplaceAll(latin1, "è", "\xe8")

	tests := []struct {
		name        string
		handler     http.HandlerFunc
		robots      http.HandlerFunc
		wantText    string
		wantErr     error
		transient   bool
		unrequested bool
	}{
		{name: "article", handler: reply(http.StatusOK, "text/html", page(sentence)), wantText: sentence},
		{name: "latin-1", handler: reply(http.StatusOK, "text/html; charset=ISO-8859-1", latin1), wantText: "médiathèque"},
		{name: "not HTML", handler: reply(http.StatusOK, "application/pdf", "%PDF")},
		{name: "too large", handler: reply(http.StatusOK, "text/html", page(strings.Repeat("a", 6<<20/8)))},
		{
			name:        "disallowed",
			handler:     reply(http.StatusOK, "text/html", page(sentence)),
			robots:      reply(http.StatusOK, "text/plain", "User-agent: *\nDisallow: /a"),
			wantErr:     domain.ErrRefused,
			unrequested: true,
		},
		{name: "forbidden", handler: reply(http.StatusForbidden, "text/plain", ""), wantErr: domain.ErrRefused},
		{name: "gone", handler: reply(http.StatusNotFound, "text/plain", ""), wantErr: domain.ErrPermanent},
		{
			name:    "disallowed despite malformed lines",
			handler: reply(http.StatusOK, "text/html", page(sentence)),
			robots: reply(http.StatusOK, "text/plain",
				"\ufeffDisallow: /x\nUser-agent: *\nCrawl-delay: ten\nDisallow: /a # comment"),
			wantErr:     domain.ErrRefused,
			unrequested: true,
		},
		{
			name:        "robots.txt unavailable",
			handler:     reply(http.StatusOK, "text/html", page(sentence)),
			robots:      reply(http.StatusInternalServerError, "text/plain", ""),
			transient:   true,
			unrequested: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requested := false
			routes := map[string]http.HandlerFunc{"/a": func(w http.ResponseWriter, r *http.Request) {
				requested = true
				tt.handler(w, r)
			}}
			if tt.robots != nil {
				routes["/robots.txt"] = tt.robots
			}
			server := serve(t, routes)
			web := repository.NewWeb(&fakeHosts{}, anyAddress)

			text, err := web.FetchPage(t.Context(), server.URL+"/a")

			assert.Equal(t, !tt.unrequested, requested)
			switch {
			case tt.transient:
				require.Error(t, err)
				assert.NotErrorIs(t, err, domain.ErrPermanent)
			case tt.wantErr != nil:
				assert.ErrorIs(t, err, tt.wantErr)
				assert.ErrorIs(t, err, domain.ErrPermanent)
				assert.Equal(t, errors.Is(tt.wantErr, domain.ErrRefused), errors.Is(err, domain.ErrRefused))
			case tt.wantText != "":
				require.NoError(t, err)
				assert.Contains(t, text, tt.wantText)
			default:
				require.NoError(t, err)
				assert.Empty(t, text)
			}
		})
	}
}

func TestWebPoliteness(t *testing.T) {
	routes := map[string]http.HandlerFunc{
		"/old": func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/new", http.StatusFound) },
		"/new": reply(http.StatusOK, "text/html", page("Text.")),
	}

	t.Run("every request takes a slot", func(t *testing.T) {
		server := serve(t, routes)
		hosts := &fakeHosts{}
		before, _ := webResponseTimes(t, "robots", "error")

		_, err := repository.NewWeb(hosts, anyAddress).FetchPage(t.Context(), server.URL+"/old")

		require.NoError(t, err)
		assert.Equal(t, []string{"127.0.0.1", "127.0.0.1", "127.0.0.1"}, hosts.reserved, "robots.txt, page, redirect")
		after, _ := webResponseTimes(t, "robots", "error")
		assert.Equal(t, before, after, "no robots.txt is a normal answer")
	})

	t.Run("busy host", func(t *testing.T) {
		server := serve(t, routes)
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()

		_, err := repository.NewWeb(&fakeHosts{busy: true}, anyAddress).FetchPage(ctx, server.URL+"/new")

		require.Error(t, err)
		assert.NotErrorIs(t, err, domain.ErrPermanent)
	})
}

func TestWebRefusesAddress(t *testing.T) {
	requested := false
	server := serve(t, map[string]http.HandlerFunc{"/": func(http.ResponseWriter, *http.Request) { requested = true }})

	_, err := repository.NewWeb(&fakeHosts{}, domain.IsPublicAddress).FetchPage(t.Context(), server.URL+"/a")

	assert.ErrorIs(t, err, domain.ErrPermanent)
	assert.False(t, requested)
}

func TestWebRedirects(t *testing.T) {
	redirect := func(target string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target, http.StatusFound) }
	}

	tests := []struct {
		name    string
		target  string
		wantErr error
	}{
		{name: "to a disallowed page", target: "/private", wantErr: domain.ErrRefused},
		{name: "loop", target: "/a", wantErr: domain.ErrPermanent},
		{name: "to an unsupported scheme", target: "ftp://example.com/a", wantErr: domain.ErrPermanent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requested := false
			server := serve(t, map[string]http.HandlerFunc{
				"/robots.txt": reply(http.StatusOK, "text/plain", "User-agent: *\nDisallow: /private"),
				"/a":          redirect(tt.target),
				"/private":    func(http.ResponseWriter, *http.Request) { requested = true },
			})

			_, err := repository.NewWeb(&fakeHosts{}, anyAddress).FetchPage(t.Context(), server.URL+"/a")

			assert.ErrorIs(t, err, tt.wantErr)
			assert.False(t, requested)
		})
	}
}

func TestWebCachesRobots(t *testing.T) {
	var robots atomic.Int32
	server := serve(t, map[string]http.HandlerFunc{
		"/robots.txt": func(http.ResponseWriter, *http.Request) { robots.Add(1) },
		"/a":          reply(http.StatusOK, "text/html", page("Text.")),
	})
	web := repository.NewWeb(&fakeHosts{}, anyAddress)

	for range 2 {
		_, err := web.FetchPage(t.Context(), server.URL+"/a")
		require.NoError(t, err)
	}

	assert.Equal(t, int32(1), robots.Load())
}

// webResponseTimes returns the count and total seconds of the requests recorded under these labels.
func webResponseTimes(t *testing.T, operation string, result string) (uint64, float64) {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "test_web_response_time_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["operation"] == operation && labels["result"] == result {
				return metric.GetHistogram().GetSampleCount(), metric.GetHistogram().GetSampleSum()
			}
		}
	}
	return 0, 0
}

func TestWebResponseTimeCoversBody(t *testing.T) {
	const delay = 200 * time.Millisecond

	server := serve(t, map[string]http.HandlerFunc{"/a": func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		assert.NoError(t, http.NewResponseController(w).Flush())
		time.Sleep(delay) // the headers are gone, the body is not
		_, _ = io.WriteString(w, page("Text."))
	}})
	_, before := webResponseTimes(t, "page", "ok")

	_, err := repository.NewWeb(&fakeHosts{}, anyAddress).FetchPage(t.Context(), server.URL+"/a")

	require.NoError(t, err)
	_, after := webResponseTimes(t, "page", "ok")
	assert.GreaterOrEqual(t, after-before, delay.Seconds())
}
