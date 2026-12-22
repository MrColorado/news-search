package service

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	resultPublished      = "published"
	resultAlreadyPending = "already_pending"
	resultError          = "error"
)

var (
	jobs           *prometheus.CounterVec
	tickDuration   *prometheus.HistogramVec
	scheduledFeeds *prometheus.GaugeVec
)

// InitMetrics must be called once, before any service is used.
func InitMetrics(namespace string) {
	jobs = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "jobs_total",
		Help:      "Fetch jobs of the due feeds, by outcome.",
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
}
