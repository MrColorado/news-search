// Package logging builds the logger of the binaries.
package logging

import (
	"fmt"

	"go.uber.org/zap"
)

// New returns a JSON logger writing at level and above.
func New(level string) (*zap.Logger, error) {
	parsed, err := zap.ParseAtomicLevel(level)
	if err != nil {
		return nil, fmt.Errorf("parse log level: %w", err)
	}
	config := zap.NewProductionConfig()
	config.Level = parsed
	return config.Build()
}
