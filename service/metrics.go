package service

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	resultPublished      = "published"
	resultAlreadyPending = "already_pending"
	resultError          = "error"

	resultPermanent = "permanent"
	resultTransient = "transient"
	resultInvalid   = "invalid"
	resultIndexed   = "indexed"
)

var (
	jobs           *prometheus.CounterVec
	tickDuration   *prometheus.HistogramVec
	scheduledFeeds *prometheus.GaugeVec
	articles       *prometheus.CounterVec
)

// InitMetrics must be called once, before any service is used.
func InitMetrics(namespace string) {
	jobs = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "jobs_total",
		Help:      "Fetch jobs, by outcome.",
	}, []string{"result"})
	// Labelless vectors stay hidden in the binaries that never use them.
	tickDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Name:      "tick_duration_seconds",
		Help:      "Duration of a scheduler tick.",
	}, nil)
	scheduledFeeds = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "feeds",
		Help:      "Number of configured feeds.",
	}, nil)
	articles = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "articles_total",
		Help:      "Articles, by what happened to them.",
	}, []string{"result"})
}
