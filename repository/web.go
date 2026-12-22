package repository

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"

	"codeberg.org/readeck/go-readability/v2"
	"github.com/mmcdole/gofeed/v2"
	"golang.org/x/net/html"
	"golang.org/x/net/html/charset"

	"github.com/MrColorado/news-search/domain"
)

const (
	maxResponseSize = 5 << 20
	maxRedirects    = 10

	operationFeed = "feed"
	operationPage = "page"
)

type document struct {
	url    *url.URL // after redirects
	header http.Header
	body   []byte // one byte over maxResponseSize when the response is larger
}

// Web reads feeds and pages, politely: one request at a time per host, robots.txt respected.
type Web struct {
	client *http.Client
	robots robotsCache
}

// NewWeb builds a client that only connects to the addresses allowAddress accepts.
func NewWeb(hosts HostReserver, allowAddress func(netip.Addr) bool) *Web {
	// Control sees every resolved address, so a DNS answer or a redirect cannot get around it.
	dialer := &net.Dialer{Control: func(_ string, address string, _ syscall.RawConn) error {
		resolved, err := netip.ParseAddrPort(address)
		if err != nil {
			return fmt.Errorf("parse address %s: %w", address, err)
		}
		if !allowAddress(resolved.Addr()) {
			return fmt.Errorf("%w: address %s is refused", domain.ErrPermanent, resolved.Addr())
		}
		return nil
	}}
	transport := &http.Transport{DialContext: dialer.DialContext, ForceAttemptHTTP2: true}
	web := &Web{robots: robotsCache{entries: map[string]robotsEntry{}}}
	web.client = &http.Client{Transport: &politeTransport{hosts: hosts, next: transport}, CheckRedirect: web.checkRedirect}
	return web
}

// checkRedirect applies to each target what applies to the first URL. A loop or a foreign
// scheme will not get better by trying again.
func (w *Web) checkRedirect(request *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return fmt.Errorf("%w: over %d redirects", domain.ErrPermanent, maxRedirects)
	}
	if request.URL.Scheme != "http" && request.URL.Scheme != "https" {
		return fmt.Errorf("%w: redirect to %s", domain.ErrPermanent, request.URL)
	}
	if request.Context().Value(operationKey{}) == operationRobots {
		return nil
	}
	return w.allowed(request.Context(), request.URL)
}

// FetchFeed returns domain.ErrNotModified when the feed has not changed since validators.
func (w *Web) FetchFeed(ctx context.Context, feedURL string, validators domain.Validators) (domain.FetchedFeed, error) {
	header := http.Header{}
	if validators.ETag != "" {
		header.Set("If-None-Match", validators.ETag)
	}
	if validators.LastModified != "" {
		header.Set("If-Modified-Since", validators.LastModified)
	}
	fetched, err := w.read(context.WithValue(ctx, operationKey{}, operationFeed), feedURL, header)
	if err != nil {
		return domain.FetchedFeed{}, err
	}
	if len(fetched.body) > maxResponseSize {
		return domain.FetchedFeed{}, fmt.Errorf("%w: feed %s is over %d bytes", domain.ErrPermanent, feedURL, maxResponseSize)
	}

	parsed, err := gofeed.NewParser().Parse(bytes.NewReader(fetched.body),
		gofeed.WithContentType(fetched.header.Get("Content-Type")), gofeed.WithBaseURL(fetched.url.String()))
	if err != nil {
		return domain.FetchedFeed{}, fmt.Errorf("%w: parse feed %s: %w", domain.ErrPermanent, feedURL, err)
	}

	feed := domain.FetchedFeed{Validators: domain.Validators{
		ETag:         fetched.header.Get("ETag"),
		LastModified: fetched.header.Get("Last-Modified"),
	}}
	for _, item := range parsed.Items {
		published := item.Published
		if published.IsZero() {
			published = item.Updated
		}
		feed.Items = append(feed.Items, domain.FeedItem{
			URL:         item.Link,
			Title:       item.Title,
			Summary:     plainText(item.Description),
			PublishedAt: published.UTC(),
		})
	}
	return feed, nil
}

// FetchPage returns the text of the article, empty when none can be extracted.
func (w *Web) FetchPage(ctx context.Context, pageURL string) (string, error) {
	fetched, err := w.read(context.WithValue(ctx, operationKey{}, operationPage), pageURL, nil)
	if err != nil {
		return "", err
	}
	contentType := fetched.header.Get("Content-Type")
	if len(fetched.body) > maxResponseSize || !isHTML(contentType) {
		return "", nil
	}
	decoded, err := charset.NewReader(bytes.NewReader(fetched.body), contentType)
	if err != nil {
		return "", nil // an unknown charset leaves no text to extract
	}
	article, err := readability.FromReader(decoded, fetched.url)
	if err != nil || article.Node == nil {
		return "", nil
	}
	var text strings.Builder
	if err := article.RenderText(&text); err != nil {
		return "", nil
	}
	return strings.TrimSpace(text.String()), nil
}

// read gets a URL that robots.txt allows.
func (w *Web) read(ctx context.Context, rawURL string, header http.Header) (document, error) {
	target, err := url.Parse(rawURL)
	if err != nil {
		return document{}, fmt.Errorf("%w: %w", domain.ErrPermanent, err)
	}
	if err := w.allowed(ctx, target); err != nil {
		return document{}, err
	}

	response, err := w.get(ctx, rawURL, header)
	if err != nil {
		return document{}, err
	}
	defer func() { _ = response.Body.Close() }() // the body has been read by then

	if err := statusError(response.StatusCode); err != nil {
		return document{}, fmt.Errorf("get %s: %w", rawURL, err)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxResponseSize+1))
	if err != nil {
		return document{}, fmt.Errorf("read %s: %w", rawURL, err)
	}
	return document{url: response.Request.URL, header: response.Header, body: body}, nil
}

func (w *Web) get(ctx context.Context, rawURL string, header http.Header) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrPermanent, err)
	}
	if header != nil {
		request.Header = header.Clone()
	}
	return w.client.Do(request)
}

// statusError classifies a status: nil, not modified, permanent, or transient.
func statusError(status int) error {
	switch {
	case status >= http.StatusOK && status < http.StatusMultipleChoices:
		return nil
	case status == http.StatusNotModified:
		return domain.ErrNotModified
	case status == http.StatusRequestTimeout || status == http.StatusTooManyRequests:
		return fmt.Errorf("status %d", status)
	case status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusUnavailableForLegalReasons:
		return fmt.Errorf("%w: status %d", domain.ErrRefused, status)
	case status >= http.StatusBadRequest && status < http.StatusInternalServerError:
		return fmt.Errorf("%w: status %d", domain.ErrPermanent, status)
	default:
		return fmt.Errorf("status %d", status)
	}
}

func isHTML(contentType string) bool {
	if contentType == "" {
		return true
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	return err == nil && (mediaType == "text/html" || mediaType == "application/xhtml+xml")
}

// plainText strips the markup a feed may put in a summary. Any tag but an inline one
// separates words.
func plainText(markup string) string {
	tokenizer := html.NewTokenizer(strings.NewReader(markup))
	var text strings.Builder
	hidden := false // inside a script or a style
	for {
		token := tokenizer.Next()
		switch token {
		case html.ErrorToken:
			return strings.Join(strings.Fields(text.String()), " ")
		case html.TextToken:
			if !hidden {
				text.Write(tokenizer.Text())
			}
		case html.StartTagToken, html.EndTagToken, html.SelfClosingTagToken:
			name, _ := tokenizer.TagName()
			switch string(name) {
			case "a", "abbr", "b", "code", "em", "i", "mark", "small", "span", "strong", "sub", "sup", "u":
			case "script", "style":
				hidden = token == html.StartTagToken
				text.WriteByte(' ')
			default:
				text.WriteByte(' ')
			}
		}
	}
}
