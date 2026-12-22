package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/MrColorado/news-search/domain"
)

const (
	articlesPerJob = 20
	// Less than this is a bot challenge or a video player, not an article.
	minTextLength = 500
	// Each step of a job (feed, article, settlement) has one deadline for all its calls,
	// shorter than the AckWait of the job.
	stepTimeout = 45 * time.Second

	articleSkipped articleState = iota
	articleHandled
	articleLeftover
)

type articleState int

// errStopJob marks a failure of our own storage: the next articles would fail the same way.
var errStopJob = errors.New("stop the job")

type Streams interface {
	ConsumeFetchJobs(ctx context.Context, partition int, handle func(context.Context, domain.Delivery)) error
	PublishArticle(ctx context.Context, article domain.Article) error
}

type FetchState interface {
	IsSeen(ctx context.Context, articleID string) (bool, error)
	MarkSeen(ctx context.Context, articleID string) error
	Validators(ctx context.Context, feedID string) (domain.Validators, error)
	SaveValidators(ctx context.Context, feedID string, validators domain.Validators) error
	PostponeFeed(ctx context.Context, feedID string, until time.Time) error
}

type Web interface {
	FetchFeed(ctx context.Context, url string, validators domain.Validators) (domain.FetchedFeed, error)
	FetchPage(ctx context.Context, url string) (string, error)
}

// Fetcher turns the fetch jobs of its partitions into articles.
type Fetcher struct {
	partitions []int
	streams    Streams
	state      FetchState
	web        Web
	logger     *zap.Logger
}

func NewFetcher(partitions []int, streams Streams, state FetchState, web Web, logger *zap.Logger) *Fetcher {
	return &Fetcher{
		partitions: partitions,
		streams:    streams,
		state:      state,
		web:        web,
		logger:     logger,
	}
}

// Run consumes every partition, one job at a time each, until ctx is done or one of them fails.
func (f *Fetcher) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var wg sync.WaitGroup
	for _, partition := range f.partitions {
		wg.Go(func() {
			if err := f.streams.ConsumeFetchJobs(ctx, partition, f.handle); err != nil {
				cancel(err)
			}
		})
	}
	wg.Wait()

	if cause := context.Cause(ctx); !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

// jobResult is what is left to do once the articles of a job have been handled.
type jobResult struct {
	transientFailures int
	leftover          int
	validators        domain.Validators
}

func (f *Fetcher) handle(ctx context.Context, delivery domain.Delivery) {
	if delivery.Invalid != nil {
		f.logger.Error("drop fetch job", zap.Error(delivery.Invalid))
		ctx, cancel := context.WithTimeout(ctx, stepTimeout)
		defer cancel()
		if err := delivery.Drop(ctx); err != nil {
			f.logger.Error("drop fetch job", zap.Error(err))
		}
		return
	}

	logger := f.logger.With(zap.String("feed", delivery.Job.Name))
	result := f.fetch(ctx, delivery, logger)
	// Shutting down: the job is not acked, so it is delivered again.
	if ctx.Err() != nil {
		return
	}
	f.settle(ctx, delivery, result, logger)
}

func (f *Fetcher) fetch(ctx context.Context, delivery domain.Delivery, logger *zap.Logger) jobResult {
	feed, err := f.fetchFeed(ctx, delivery, logger)
	switch {
	case errors.Is(err, domain.ErrNotModified):
		return jobResult{}
	case errors.Is(err, domain.ErrPermanent):
		logger.Error("fetch feed", zap.Error(err))
		return jobResult{}
	case err != nil:
		logger.Warn("fetch feed", zap.Error(err))
		return jobResult{transientFailures: 1}
	}

	job := delivery.Job
	result := jobResult{validators: feed.Validators}
	handled := 0
	listed := make(map[string]bool, len(feed.Items))
	for _, item := range feed.Items {
		if ctx.Err() != nil {
			break
		}
		canonical, err := domain.CanonicalURL(item.URL)
		if err != nil {
			articles.WithLabelValues(resultInvalid).Inc()
			logger.Warn("skip article", zap.String("title", item.Title), zap.Error(err))
			continue
		}
		id := domain.ArticleID(canonical)
		if listed[id] {
			continue
		}
		listed[id] = true

		article := domain.Article{
			ID:          id,
			URL:         canonical,
			Title:       item.Title,
			Summary:     item.Summary,
			Source:      job.Name,
			Lang:        job.Lang,
			PublishedAt: item.PublishedAt,
		}
		articleLogger := logger.With(zap.String("url", item.URL))
		state, err := f.handleArticle(ctx, delivery, article, handled == articlesPerJob, articleLogger)
		if err != nil {
			articles.WithLabelValues(resultTransient).Inc()
			articleLogger.Warn("handle article", zap.Error(err))
			result.transientFailures++
			if errors.Is(err, errStopJob) {
				break
			}
			continue
		}
		switch state {
		case articleSkipped:
		case articleHandled:
			handled++
		case articleLeftover:
			result.leftover++
		default:
			panic(fmt.Sprintf("unknown article state %d", state))
		}
	}
	return result
}

func (f *Fetcher) fetchFeed(ctx context.Context, delivery domain.Delivery, logger *zap.Logger) (domain.FetchedFeed, error) {
	ctx, cancel := context.WithTimeout(ctx, stepTimeout)
	defer cancel()

	f.extend(ctx, delivery, logger)
	previous, err := f.state.Validators(ctx, delivery.Job.FeedID)
	if err != nil {
		return domain.FetchedFeed{}, err
	}
	return f.web.FetchFeed(ctx, delivery.Job.URL, previous)
}

// handleArticle publishes a new article and only then marks it seen. A refused page leaves the
// feed summary to publish; one that will never answer is marked seen without being published.
func (f *Fetcher) handleArticle(ctx context.Context, delivery domain.Delivery,
	article domain.Article, capReached bool, logger *zap.Logger,
) (articleState, error) {
	ctx, cancel := context.WithTimeout(ctx, stepTimeout)
	defer cancel()

	seen, err := f.state.IsSeen(ctx, article.ID)
	switch {
	case err != nil:
		return articleSkipped, fmt.Errorf("%w: %w", errStopJob, err)
	case seen:
		return articleSkipped, nil
	case capReached:
		return articleLeftover, nil
	}

	f.extend(ctx, delivery, logger)
	text, err := f.web.FetchPage(ctx, article.URL)
	switch {
	case errors.Is(err, domain.ErrRefused):
		logger.Info("page refused, publishing the feed summary", zap.Error(err))
	case errors.Is(err, domain.ErrPermanent):
		logger.Warn("give up on article", zap.Error(err))
		if err := f.markSeen(ctx, article.ID); err != nil {
			return articleSkipped, err
		}
		articles.WithLabelValues(resultPermanent).Inc()
		return articleHandled, nil
	case err != nil:
		return articleSkipped, err
	case len(text) < minTextLength:
		logger.Info("no text extracted, publishing the feed summary", zap.Int("length", len(text)))
		text = ""
	}
	article.Text = text
	article.FetchedAt = time.Now().UTC()

	if err := f.streams.PublishArticle(ctx, article); err != nil {
		return articleSkipped, fmt.Errorf("%w: %w", errStopJob, err)
	}
	if err := f.markSeen(ctx, article.ID); err != nil {
		return articleSkipped, err
	}
	articles.WithLabelValues(resultPublished).Inc()
	return articleHandled, nil
}

// settle acks before setting the next fetch time: while the job is pending, the scheduler
// cannot publish the feed again and would push its time 600 s ahead.
func (f *Fetcher) settle(ctx context.Context, delivery domain.Delivery, result jobResult, logger *zap.Logger) {
	job := delivery.Job
	outcome := domain.Outcome(result.transientFailures, result.leftover)
	jobs.WithLabelValues(string(outcome)).Inc()

	ctx, cancel := context.WithTimeout(ctx, stepTimeout)
	defer cancel()
	// Only a fully handled feed may answer "not modified" next time.
	if outcome == domain.OutcomeComplete && result.validators != (domain.Validators{}) {
		if err := f.state.SaveValidators(ctx, job.FeedID, result.validators); err != nil {
			logger.Error("save validators", zap.Error(err))
		}
	}
	if err := delivery.Done(ctx); err != nil {
		logger.Error("ack fetch job", zap.Error(err))
		return
	}
	if err := f.state.PostponeFeed(ctx, job.FeedID, time.Now().Add(outcome.NextDelay(job.Interval))); err != nil {
		logger.Error("set next fetch time", zap.Error(err))
	}
}

// extend keeps the job from being delivered again while it is worked on.
func (f *Fetcher) extend(ctx context.Context, delivery domain.Delivery, logger *zap.Logger) {
	if err := delivery.InProgress(ctx); err != nil {
		logger.Warn("extend fetch job", zap.Error(err))
	}
}

func (f *Fetcher) markSeen(ctx context.Context, articleID string) error {
	if err := f.state.MarkSeen(ctx, articleID); err != nil {
		return fmt.Errorf("%w: %w", errStopJob, err)
	}
	return nil
}
