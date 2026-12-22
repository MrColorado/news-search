package repository

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/MrColorado/news-search/domain"
)

const (
	resultOK             = "ok"
	resultAlreadyPending = "already_pending"
	resultError          = "error"
	resultNotModified    = "not_modified"
	resultTruncated      = "truncated"
)

var (
	valkeyResponseTime *prometheus.HistogramVec
	natsResponseTime   *prometheus.HistogramVec
	bleveResponseTime  *prometheus.HistogramVec
	webResponseTime    *prometheus.HistogramVec
)

// InitMetrics must be called once, before any repository is used.
func InitMetrics(namespace string) {
	valkeyResponseTime = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Subsystem: "valkey",
		Name:      "response_time_seconds",
		Help:      "Duration of the Valkey operations.",
	}, []string{"operation", "result"})
	natsResponseTime = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Subsystem: "nats",
		Name:      "response_time_seconds",
		Help:      "Duration of the NATS operations.",
	}, []string{"operation", "result"})
	bleveResponseTime = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Subsystem: "bleve",
		Name:      "response_time_seconds",
		Help:      "Duration of the index operations.",
	}, []string{"operation", "result"})
	webResponseTime = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Subsystem: "web",
		Name:      "response_time_seconds",
		Help:      "Duration of the web requests, without the wait for a slot.",
	}, []string{"operation", "result"})
}

func observeBleve(operation string, start time.Time, err *error) {
	result := resultOK
	if *err != nil {
		result = resultError
	}
	bleveResponseTime.WithLabelValues(operation, result).Observe(time.Since(start).Seconds())
}

func observeValkey(operation string, start time.Time, err *error) {
	result := resultOK
	if *err != nil {
		result = resultError
	}
	valkeyResponseTime.WithLabelValues(operation, result).Observe(time.Since(start).Seconds())
}

func observeNATS(operation string, start time.Time, err *error) {
	result := resultOK
	switch {
	case errors.Is(*err, domain.ErrJobPending):
		result = resultAlreadyPending
	case *err != nil:
		result = resultError
	}
	natsResponseTime.WithLabelValues(operation, result).Observe(time.Since(start).Seconds())
}

func observeWeb(ctx context.Context, start time.Time, response *http.Response, err error) {
	operation, _ := ctx.Value(operationKey{}).(string) // set by every caller of the transport
	result := resultOK
	switch {
	case err != nil:
		result = resultError
	case response.StatusCode == http.StatusNotModified:
		result = resultNotModified
	// Most sites have no robots.txt: a 404 there is an answer, not a failure.
	case operation == operationRobots && response.StatusCode == http.StatusNotFound:
	case response.StatusCode >= http.StatusBadRequest:
		result = resultError
	}
	webResponseTime.WithLabelValues(operation, result).Observe(time.Since(start).Seconds())
}

func observeArticle(start time.Time, truncated bool, err error) {
	result := resultOK
	switch {
	case err != nil:
		result = resultError
	case truncated:
		result = resultTruncated
	}
	natsResponseTime.WithLabelValues(operationPublishArticle, result).Observe(time.Since(start).Seconds())
}
