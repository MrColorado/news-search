package domain

import (
	"context"
	"fmt"
	"net/netip"
	"time"
)

const (
	OutcomeComplete JobOutcome = "complete"
	OutcomePartial  JobOutcome = "partial"
	OutcomeFailed   JobOutcome = "failed"

	retryDelay = 30 * time.Second
)

type FetchJob struct {
	FeedID   string
	Name     string
	URL      string
	Lang     Language
	Interval time.Duration
}

// Validators are what a server gave to ask later whether a document changed.
type Validators struct {
	ETag         string
	LastModified string
}

type FeedItem struct {
	URL         string
	Title       string
	Summary     string
	PublishedAt time.Time
}

type FetchedFeed struct {
	Items      []FeedItem
	Validators Validators
}

// Delivery is a fetch job received from the queue, with the ways to settle it.
type Delivery struct {
	Job        FetchJob
	Invalid    error // set when the job cannot be decoded
	InProgress func(ctx context.Context) error
	Done       func(ctx context.Context) error // acks and waits for the confirmation
	Drop       func(ctx context.Context) error // gives up on the job for good
}

type JobOutcome string

// Outcome sums up a job: leftover counts the new articles it did not get to.
func Outcome(transientFailures int, leftover int) JobOutcome {
	switch {
	case transientFailures > 0:
		return OutcomeFailed
	case leftover > 0:
		return OutcomePartial
	default:
		return OutcomeComplete
	}
}

// NextDelay is how long to wait before fetching the feed again.
func (o JobOutcome) NextDelay(interval time.Duration) time.Duration {
	switch o {
	case OutcomeComplete:
		return interval
	case OutcomePartial:
		return 0
	case OutcomeFailed:
		return retryDelay
	default:
		panic(fmt.Sprintf("unknown job outcome %q", o))
	}
}

// IsPublicAddress tells whether a link taken from the web may be fetched from addr.
func IsPublicAddress(addr netip.Addr) bool {
	addr = addr.Unmap()
	return addr.IsGlobalUnicast() && !addr.IsPrivate()
}
