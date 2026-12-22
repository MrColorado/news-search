// Package config holds the settings several binaries share.
package config

import (
	"fmt"

	"github.com/spf13/pflag"
)

const (
	FlagPartitionCount = "partition-count"

	defaultPartitionCount = 64
)

func AddPartitionCount(flags *pflag.FlagSet) {
	flags.Int(FlagPartitionCount, defaultPartitionCount, "number of fetch partitions, the same for the scheduler and the fetchers")
}

func CheckPartitionCount(partitionCount int) error {
	if partitionCount < 1 {
		return fmt.Errorf("%s must be at least 1", FlagPartitionCount)
	}
	return nil
}
