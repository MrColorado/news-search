package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/zap"

	"github.com/MrColorado/news-search/domain"
)

const (
	consumeRetryInterval = 2 * time.Second
	queueTimeout         = 5 * time.Second
)

type ArticleQueue interface {
	EnsureArticlesStream(ctx context.Context) error
	ArticleStreamCreated(ctx context.Context) (time.Time, error)
	ConsumeArticles(ctx context.Context, created time.Time, after uint64, handle func(context.Context, []domain.ArticleDelivery) error) error
}

type ArticleIndex interface {
	Position(ctx context.Context) (domain.StreamPosition, error)
	Upsert(ctx context.Context, articles []domain.Article, position domain.StreamPosition) error
}

// Indexer writes the articles of the stream to the index.
type Indexer struct {
	queue  ArticleQueue
	index  ArticleIndex
	logger *zap.Logger
}

func NewIndexer(queue ArticleQueue, index ArticleIndex, logger *zap.Logger) *Indexer {
	return &Indexer{queue: queue, index: index, logger: logger}
}

// Run consumes until ctx is done, starting again from the stored position after a failure.
func (i *Indexer) Run(ctx context.Context) {
	i.run(ctx, consumeRetryInterval)
}

func (i *Indexer) run(ctx context.Context, retryInterval time.Duration) {
	i.consumeAndLog(ctx)

	ticker := time.NewTicker(retryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			i.consumeAndLog(ctx)
		}
	}
}

func (i *Indexer) consumeAndLog(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if err := i.consume(ctx); err != nil {
		i.logger.Error("consume articles", zap.Error(err))
	}
}

func (i *Indexer) consume(ctx context.Context) error {
	created, position, err := i.resumePoint(ctx)
	if err != nil {
		return err
	}
	return i.queue.ConsumeArticles(ctx, created, position, func(ctx context.Context, deliveries []domain.ArticleDelivery) error {
		return i.handle(ctx, created, deliveries)
	})
}

// resumePoint tells which stream is read, and after which sequence.
func (i *Indexer) resumePoint(ctx context.Context) (time.Time, uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, queueTimeout)
	defer cancel()

	if err := i.queue.EnsureArticlesStream(ctx); err != nil {
		return time.Time{}, 0, err
	}
	created, err := i.queue.ArticleStreamCreated(ctx)
	if err != nil {
		return time.Time{}, 0, err
	}
	// Without a position, the zero one resumes from the start.
	position, err := i.index.Position(ctx)
	if err != nil && !errors.Is(err, domain.ErrNoPosition) {
		return time.Time{}, 0, err
	}
	return created, position.ResumeAfter(created), nil
}

// handle writes a batch and the position after it. An error leaves both unwritten.
func (i *Indexer) handle(ctx context.Context, streamCreated time.Time, deliveries []domain.ArticleDelivery) error {
	valid := make([]domain.Article, 0, len(deliveries))
	position := domain.StreamPosition{StreamCreated: streamCreated}
	for _, delivery := range deliveries {
		position.Sequence = delivery.Sequence
		if delivery.Invalid != nil {
			i.logger.Error("skip article", zap.Uint64("sequence", delivery.Sequence), zap.Error(delivery.Invalid))
			articles.WithLabelValues(resultInvalid).Inc()
			continue
		}
		valid = append(valid, delivery.Article)
	}
	if err := i.index.Upsert(ctx, valid, position); err != nil {
		articles.WithLabelValues(resultError).Add(float64(len(valid)))
		return fmt.Errorf("index up to sequence %d: %w", position.Sequence, err)
	}
	articles.WithLabelValues(resultIndexed).Add(float64(len(valid)))
	return nil
}
