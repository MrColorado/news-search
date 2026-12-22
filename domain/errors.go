package domain

import (
	"errors"
	"fmt"
)

var (
	ErrJobPending  = errors.New("a job is already pending for this feed")
	ErrNotModified = errors.New("not modified")
	ErrPermanent   = errors.New("permanent failure")
	// ErrRefused is a permanent failure: the site does not let us read a page that exists.
	ErrRefused = fmt.Errorf("%w: refused by the site", ErrPermanent)

	ErrInvalidQuery = errors.New("invalid query")
	ErrNoPosition   = errors.New("no read position")
)
