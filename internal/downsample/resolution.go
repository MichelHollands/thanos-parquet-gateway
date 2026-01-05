// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package downsample

import (
	"errors"

	"gopkg.in/alecthomas/kingpin.v2"
)

type Resolution int64

const (
	ResolutionRaw Resolution = 0
	Resolution5m  Resolution = 5 * 60 * 1000  // 5 minutes in milliseconds
	Resolution1h  Resolution = 60 * 60 * 1000 // 1 hour in milliseconds
)

func (r *Resolution) Set(value string) (err error) {
	*r, err = ParseResolution(value)
	return err
}

func (r Resolution) String() string {
	switch r {
	case ResolutionRaw:
		return "raw"
	case Resolution5m:
		return "5m"
	case Resolution1h:
		return "1h"
	default:
		return "raw"
	}
}

func ParseResolution(s string) (Resolution, error) {
	switch s {
	case "raw":
		return ResolutionRaw, nil
	case "5m":
		return Resolution5m, nil
	case "1h":
		return Resolution1h, nil
	default:
		return 0, errors.New("unknown resolution")
	}
}

func ResolutionVar(flags *kingpin.FlagClause, target *Resolution) {
	flags.SetValue((*Resolution)(target))
}
