// Package api serves the public HTTP API.
package api

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/MrColorado/news-search/domain"
	"github.com/MrColorado/news-search/service"
)

const searchTimeout = 2 * time.Second

type searchResponse struct {
	Results []searchResult `json:"results"`
}

type searchResult struct {
	Title       string    `json:"title"`
	URL         string    `json:"url"`
	Source      string    `json:"source"`
	Lang        string    `json:"lang"`
	PublishedAt time.Time `json:"published_at"`
	Snippet     string    `json:"snippet"`
	Score       float64   `json:"score"`
}

type SearchController struct {
	logger        *zap.Logger
	searchService service.SearchService
}

// SetupSearchController registers GET /search on the router.
func SetupSearchController(router *gin.Engine, srv service.SearchService, logger *zap.Logger) {
	controller := &SearchController{logger: logger, searchService: srv}
	router.GET("/search", controller.SearchHandler)
}

func (s *SearchController) SearchHandler(c *gin.Context) {
	query, err := queryOf(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), searchTimeout)
	defer cancel()
	results, err := s.searchService.Search(ctx, query)
	if err != nil {
		s.logger.Error("search", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "search failed"})
		return
	}
	c.JSON(http.StatusOK, responseOf(results))
}

func queryOf(c *gin.Context) (domain.SearchQuery, error) {
	limit := domain.DefaultSearchLimit
	if raw := c.Query("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			return domain.SearchQuery{}, domain.ErrInvalidQuery
		}
		limit = parsed
	}
	return domain.NewSearchQuery(c.Query("q"), domain.Language(c.Query("lang")), limit)
}

func responseOf(results []domain.SearchResult) searchResponse {
	response := searchResponse{Results: make([]searchResult, 0, len(results))}
	for _, result := range results {
		response.Results = append(response.Results, searchResult{
			Title:       result.Title,
			URL:         result.URL,
			Source:      result.Source,
			Lang:        string(result.Lang),
			PublishedAt: result.PublishedAt,
			Snippet:     result.Snippet,
			Score:       result.Score,
		})
	}
	return response
}
