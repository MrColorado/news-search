package domain_test

import (
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/MrColorado/news-search/domain"
)

func TestOutcome(t *testing.T) {
	const interval = 5 * time.Minute

	tests := []struct {
		name      string
		transient int
		leftover  int
		want      domain.JobOutcome
		wantDelay time.Duration
	}{
		{name: "everything handled", want: domain.OutcomeComplete, wantDelay: interval},
		{name: "articles left over", leftover: 3, want: domain.OutcomePartial},
		{name: "transient failure", transient: 1, want: domain.OutcomeFailed, wantDelay: 30 * time.Second},
		{name: "failure and leftover", transient: 1, leftover: 3, want: domain.OutcomeFailed, wantDelay: 30 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			outcome := domain.Outcome(tt.transient, tt.leftover)

			assert.Equal(t, tt.want, outcome)
			assert.Equal(t, tt.wantDelay, outcome.NextDelay(interval))
		})
	}
}

func TestIsPublicAddress(t *testing.T) {
	tests := []struct {
		address string
		want    bool
	}{
		{address: "93.184.216.34", want: true},
		{address: "2606:4700::1111", want: true},
		{address: "127.0.0.1"},
		{address: "10.0.0.1"},
		{address: "172.18.0.2"},
		{address: "192.168.1.1"},
		{address: "169.254.169.254"},
		{address: "::1"},
		{address: "fd00::1"},
		{address: "0.0.0.0"},
		{address: "::ffff:127.0.0.1"},
	}

	for _, tt := range tests {
		t.Run(tt.address, func(t *testing.T) {
			assert.Equal(t, tt.want, domain.IsPublicAddress(netip.MustParseAddr(tt.address)))
		})
	}
}
