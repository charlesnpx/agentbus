package agycli

import (
	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/engine/adapter/internal/cliadapter"
)

const (
	MinimumKnownGoodVersion = "1.5.21"
	StreamSchema            = "agy-acp-v1"
)

// Options configures the Antigravity CLI (agy) ACP backend.
type Options struct {
	Binary           string
	SupportedModels  []string
	SupportedEfforts []string
}

// New constructs the Antigravity CLI ACP backend.
func New(opts Options) engine.Backend {
	efforts := opts.SupportedEfforts
	if len(efforts) == 0 {
		efforts = []string{"low", "medium", "high", "xhigh", "max"}
	}
	driver := newACPDriver(opts.Binary)
	return &cliadapter.Backend{
		NameValue:      "agy",
		Binary:         opts.Binary,
		MinimumVersion: MinimumKnownGoodVersion,
		StreamSchema:   StreamSchema,
		AllowedModels:  cliadapter.StringSet(opts.SupportedModels...),
		AllowedEfforts: cliadapter.StringSet(efforts...),
		Driver:         driver,
	}
}
