package runc

import (
	"time"

	"github.com/moby/buildkit/executor/oci"
)

// EarthOpt holds the fork-only NewWorkerOpt arguments.
//
// earth-specific: one struct param after upstream's own args keeps the
// signature diff to a single token, so upstream appending params (v0.34 adds a
// variadic tail) never conflicts with the fork.
type EarthOpt struct {
	Hooks           []oci.OciHook
	SampleFrequency time.Duration
}
