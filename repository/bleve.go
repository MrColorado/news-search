package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/blevesearch/bleve/v2"
	"github.com/blevesearch/bleve/v2/analysis/lang/en"
	"github.com/blevesearch/bleve/v2/analysis/lang/fr"
	"github.com/blevesearch/bleve/v2/mapping"
	"github.com/blevesearch/bleve/v2/search"
	"github.com/blevesearch/bleve/v2/search/highlight/highlighter/html"
	"github.com/blevesearch/bleve/v2/search/query"
	index_api "github.com/blevesearch/bleve_index_api"

	"github.com/MrColorado/news-search/domain"
)

const (
	// One field per language, each with its own analyzer and BM25 statistics.
	titleField     = "title_"
	textField      = "text_"
	urlField       = "url"
	sourceField    = "source"
	langField      = "lang"
	publishedField = "published_at"

	titleBoost = 2

	operationUpsert = "upsert"
	operationSearch = "search"
)

var positionKey = []byte("position")

// ScoreFunc turns the relevance of a match into its score.
type ScoreFunc = func(publishedAt time.Time, relevance float64) float64

type streamPosition struct {
	StreamCreated time.Time `json:"stream_created"`
	Sequence      uint64    `json:"sequence"`
}

// Bleve is the article index, which also keeps the read position of the stream.
type Bleve struct {
	index bleve.Index
}

// IndexMapping describes the indexed articles. Changing it means rebuilding the index.
func IndexMapping() mapping.IndexMapping {
	document := bleve.NewDocumentStaticMapping()
	for lang, analyzer := range map[domain.Language]string{domain.LanguageEN: en.AnalyzerName, domain.LanguageFR: fr.AnalyzerName} {
		text := bleve.NewTextFieldMapping()
		text.Analyzer = analyzer
		document.AddFieldMappingsAt(titleField+string(lang), text)
		document.AddFieldMappingsAt(textField+string(lang), text)
	}
	stored := bleve.NewTextFieldMapping()
	stored.Index = false
	stored.IncludeInAll = false
	stored.IncludeTermVectors = false
	stored.DocValues = false
	document.AddFieldMappingsAt(urlField, stored)
	document.AddFieldMappingsAt(sourceField, stored)
	document.AddFieldMappingsAt(langField, stored)
	document.AddFieldMappingsAt(publishedField, bleve.NewDateTimeFieldMapping())

	indexMapping := bleve.NewIndexMapping()
	indexMapping.ScoringModel = index_api.BM25Scoring
	indexMapping.DefaultMapping = document
	return indexMapping
}

// OpenBleve opens the index at path, creating it when there is none.
func OpenBleve(path string) (*Bleve, error) {
	index, err := bleve.Open(path)
	if errors.Is(err, bleve.ErrorIndexPathDoesNotExist) {
		index, err = bleve.New(path, IndexMapping())
	}
	if err != nil {
		return nil, fmt.Errorf("open index %s: %w", path, err)
	}
	return NewBleve(index), nil
}

func NewBleve(index bleve.Index) *Bleve {
	return &Bleve{index: index}
}

// Upsert writes the articles and the position in one batch: both are on disk, or neither.
func (b *Bleve) Upsert(ctx context.Context, articles []domain.Article, position domain.StreamPosition) (err error) {
	defer observeBleve(operationUpsert, time.Now(), &err)

	if err := ctx.Err(); err != nil {
		return err
	}
	batch := b.index.NewBatch()
	for _, article := range articles {
		lang := string(article.Lang)
		err := batch.Index(article.ID, map[string]any{
			titleField + lang: article.Title,
			textField + lang:  article.Body(),
			urlField:          article.URL,
			sourceField:       article.Source,
			langField:         lang,
			publishedField:    article.Date(),
		})
		if err != nil {
			return fmt.Errorf("index article %s: %w", article.ID, err)
		}
	}
	encoded, err := json.Marshal(streamPosition{StreamCreated: position.StreamCreated, Sequence: position.Sequence})
	if err != nil {
		return fmt.Errorf("encode position: %w", err)
	}
	batch.SetInternal(positionKey, encoded)
	if err := b.index.Batch(batch); err != nil {
		return fmt.Errorf("write batch of %d articles: %w", len(articles), err)
	}
	return nil
}

// Position returns domain.ErrNoPosition on an index nothing was written to.
func (b *Bleve) Position(context.Context) (domain.StreamPosition, error) {
	encoded, err := b.index.GetInternal(positionKey)
	if err != nil {
		return domain.StreamPosition{}, fmt.Errorf("read position: %w", err)
	}
	if encoded == nil {
		return domain.StreamPosition{}, domain.ErrNoPosition
	}
	var position streamPosition
	if err := json.Unmarshal(encoded, &position); err != nil {
		return domain.StreamPosition{}, fmt.Errorf("decode position: %w", err)
	}
	return domain.StreamPosition{StreamCreated: position.StreamCreated, Sequence: position.Sequence}, nil
}

// Search scores every match with score and returns the best ones.
func (b *Bleve) Search(ctx context.Context, wanted domain.SearchQuery, score ScoreFunc) (results []domain.SearchResult, err error) {
	defer observeBleve(operationSearch, time.Now(), &err)

	request := bleve.NewSearchRequestOptions(scoredQuery(wanted, b.searchedText(wanted), score), wanted.Limit, 0, false)
	request.Highlight = bleve.NewHighlightWithStyle(html.Name)
	request.Fields = []string{urlField, sourceField, langField, publishedField}
	for _, lang := range wanted.Languages {
		request.Fields = append(request.Fields, titleField+string(lang))
		request.Highlight.AddField(textField + string(lang))
	}

	response, err := b.index.SearchInContext(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("search: %w", err)
	}
	results = make([]domain.SearchResult, 0, len(response.Hits))
	for _, hit := range response.Hits {
		result, err := resultOf(hit)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	return results, nil
}

// Check reports whether the index can be read.
func (b *Bleve) Check(context.Context) error {
	if _, err := b.index.DocCount(); err != nil {
		return fmt.Errorf("read index: %w", err)
	}
	return nil
}

func (b *Bleve) Close() error {
	return b.index.Close()
}

// searchedText is the text to match. A search in several languages loses the stop words of
// all of them: "the" is rare in French, so it would outweigh the other words.
func (b *Bleve) searchedText(wanted domain.SearchQuery) string {
	if len(wanted.Languages) < 2 {
		return wanted.Text
	}
	words := strings.FieldsFunc(wanted.Text, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r) && r != '\'' && r != '’'
	})
	var kept []string
	for _, word := range words {
		if !b.isStopWord(word, wanted.Languages) {
			kept = append(kept, word)
		}
	}
	return strings.Join(kept, " ")
}

func (b *Bleve) isStopWord(word string, languages []domain.Language) bool {
	for _, lang := range languages {
		indexMapping := b.index.Mapping()
		analyzer := indexMapping.AnalyzerNamed(indexMapping.AnalyzerNameForPath(textField + string(lang)))
		if len(analyzer.Analyze([]byte(word))) == 0 {
			return true
		}
	}
	return false
}

func scoredQuery(wanted domain.SearchQuery, text string, score ScoreFunc) query.Query {
	var matches []query.Query
	for _, lang := range wanted.Languages {
		title := bleve.NewMatchQuery(text)
		title.SetField(titleField + string(lang))
		title.SetBoost(titleBoost)
		body := bleve.NewMatchQuery(text)
		body.SetField(textField + string(lang))
		matches = append(matches, title, body)
	}
	rescore := func(_ context.Context, hit *search.DocumentMatch) (float64, error) {
		publishedAt, err := publishedAtOf(hit)
		if err != nil {
			return 0, err
		}
		return score(publishedAt, hit.Score), nil
	}
	return query.NewCustomScoreQueryWithScorer(bleve.NewDisjunctionQuery(matches...), rescore, []string{publishedField}, nil)
}

func resultOf(hit *search.DocumentMatch) (domain.SearchResult, error) {
	publishedAt, err := publishedAtOf(hit)
	if err != nil {
		return domain.SearchResult{}, err
	}
	lang := stringField(hit, langField)
	result := domain.SearchResult{
		Title:       stringField(hit, titleField+lang),
		URL:         stringField(hit, urlField),
		Source:      stringField(hit, sourceField),
		Lang:        domain.Language(lang),
		PublishedAt: publishedAt,
		Score:       hit.Score,
	}
	if fragments := hit.Fragments[textField+lang]; len(fragments) > 0 {
		result.Snippet = fragments[0]
	}
	return result, nil
}

func publishedAtOf(hit *search.DocumentMatch) (time.Time, error) {
	publishedAt, err := time.Parse(time.RFC3339Nano, stringField(hit, publishedField))
	if err != nil {
		return time.Time{}, fmt.Errorf("publication date of %s: %w", hit.ID, err)
	}
	return publishedAt, nil
}

func stringField(hit *search.DocumentMatch, name string) string {
	value, _ := hit.Fields[name].(string)
	return value
}
