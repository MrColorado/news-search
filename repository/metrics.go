package repository

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	resultOK    = "ok"
	resultError = "error"
)

var valkeyResponseTime *prometheus.HistogramVec

// InitMetrics must be called once, before any repository is used.
func InitMetrics(namespace string) {
	valkeyResponseTime = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Subsystem: "valkey",
		Name:      "response_time_seconds",
		Help:      "Duration of the Valkey operations.",
	}, []string{"operation", "result"})
}

func observeValkey(operation string, start time.Time, err *error) {
	result := resultOK
	if *err != nil {
		result = resultError
	}
	valkeyResponseTime.WithLabelValues(operation, result).Observe(time.Since(start).Seconds())
}
