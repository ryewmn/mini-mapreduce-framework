// Package jobs holds the concrete Mapper/Reducer implementations shipped
// with this framework, plus a small registry for CLI lookup.
package jobs

import (
	"fmt"
	"sort"

	"github.com/ryanrico/mini-mapreduce-framework/internal/framework"
)

// Builder constructs a Job. Some jobs (e.g. topwords) need parameters at
// build time, so a closure-style builder is cleaner than a plain Job value.
type Builder func(opts Options) framework.Job

// Options carries optional flags passed from the CLI. Jobs ignore fields
// they don't care about.
type Options struct {
	// TopN is consumed by the topwords job.
	TopN int
}

// registry is package-private; callers go through Get / List / Names.
var registry = map[string]registration{}

type registration struct {
	name        string
	description string
	build       Builder
}

func register(name, description string, b Builder) {
	registry[name] = registration{name: name, description: description, build: b}
}

// Get returns the Job for the given name, or an error if unknown.
func Get(name string, opts Options) (framework.Job, error) {
	r, ok := registry[name]
	if !ok {
		return framework.Job{}, fmt.Errorf("unknown job %q (try `mapreduce list`)", name)
	}
	return r.build(opts), nil
}

// JobInfo is a small DTO for `mapreduce list`.
type JobInfo struct {
	Name        string
	Description string
}

// List returns all registered jobs sorted by name.
func List() []JobInfo {
	out := make([]JobInfo, 0, len(registry))
	for _, r := range registry {
		out = append(out, JobInfo{Name: r.name, Description: r.description})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
