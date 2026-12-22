package repository

import (
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/MrColorado/news-search/domain"
)

const (
	resultOK             = "ok"
	resultAlreadyPending = "already_pending"
	resultError          = "error"
)

var (
	valkeyResponseTime *prometheus.HistogramVec
	natsResponseTime   *prometheus.HistogramVec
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
