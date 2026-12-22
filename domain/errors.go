package domain

import "errors"

var (
	ErrJobPending  = errors.New("a job is already pending for this feed")
	ErrNotModified = errors.New("not modified")
	ErrPermanent   = errors.New("permanent failure")
)
