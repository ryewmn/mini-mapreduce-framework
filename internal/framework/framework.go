// Package framework provides the core MapReduce engine.
//
// The pipeline is intentionally tiny: read input files, call the user's
// Mapper for every line, group intermediate (key, value) pairs by key,
// sort the keys, then call the user's Reducer for each key.
package framework

import (
	"fmt"
	"io"
	"sort"

	"github.com/ryanrico/mini-mapreduce-framework/internal/input"
	"github.com/ryanrico/mini-mapreduce-framework/internal/output"
	"github.com/ryanrico/mini-mapreduce-framework/internal/shuffle"
)

// Mapper transforms a single input record (key, value) into zero or more
// intermediate (key, value) pairs by calling emit.
//
// For file inputs the engine passes the filename as key and the line as value.
type Mapper interface {
	Map(key, value string, emit func(k, v string))
}

// Reducer collapses all intermediate values for a single key into zero or
// more final (key, value) pairs by calling emit.
type Reducer interface {
	Reduce(key string, values []string, emit func(k, v string))
}

// PostProcessor optionally transforms the final reducer output before it
// is written to disk. Most jobs leave this nil; topwords uses it to sort
// by count and keep only the top N. Real MapReduce systems achieve this
// with a second job or a custom partitioner, but a post-hook is more
// approachable in a single-process toy.
type PostProcessor interface {
	PostProcess(pairs []shuffle.Pair) []shuffle.Pair
}

// Job is a named pair of Mapper and Reducer, with an optional post step.
type Job struct {
	Name    string
	Mapper  Mapper
	Reducer Reducer
	Post    PostProcessor
}

// Config controls a single Run invocation.
type Config struct {
	InputPath  string
	OutputPath string
	// Logger receives stage progress messages. If nil, logs are discarded.
	Logger io.Writer
}

// Run executes the job end-to-end on the local filesystem.
//
// Stages:
//  1. MAP    - read each input file line by line and call Mapper.Map
//  2. SHUFFLE - group intermediate pairs by key and sort keys
//  3. REDUCE - call Reducer.Reduce for each key group
//  4. OUTPUT - write final (key, value) pairs to a single results file
func Run(job Job, cfg Config) error {
	logf := func(format string, args ...any) {
		if cfg.Logger == nil {
			return
		}
		fmt.Fprintf(cfg.Logger, format+"\n", args...)
	}

	files, err := input.ListFiles(cfg.InputPath)
	if err != nil {
		return fmt.Errorf("list input files: %w", err)
	}
	if len(files) == 0 {
		return fmt.Errorf("no input files found at %q", cfg.InputPath)
	}

	// MAP stage -------------------------------------------------------------
	logf("[%s] MAP stage starting (%d %s)", job.Name, len(files), pluralize("file", len(files)))
	var intermediate []shuffle.Pair
	emit := func(k, v string) {
		intermediate = append(intermediate, shuffle.Pair{Key: k, Value: v})
	}
	var lineCount int
	for _, path := range files {
		err := input.ReadLines(path, func(line string) {
			lineCount++
			job.Mapper.Map(path, line, emit)
		})
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
	}
	logf("[%s] MAP stage emitted %d pairs from %d lines", job.Name, len(intermediate), lineCount)

	// SHUFFLE stage ---------------------------------------------------------
	groups := shuffle.GroupByKey(intermediate)
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	logf("[%s] SHUFFLE stage: %d keys", job.Name, len(keys))

	// REDUCE stage ----------------------------------------------------------
	var final []shuffle.Pair
	reduceEmit := func(k, v string) {
		final = append(final, shuffle.Pair{Key: k, Value: v})
	}
	for _, k := range keys {
		job.Reducer.Reduce(k, groups[k], reduceEmit)
	}
	logf("[%s] REDUCE stage: %d output pairs", job.Name, len(final))

	// Optional post step (e.g. topwords sort + truncate).
	if job.Post != nil {
		final = job.Post.PostProcess(final)
		logf("[%s] POST stage: %d output pairs after post-processing", job.Name, len(final))
	}

	// OUTPUT ----------------------------------------------------------------
	outPath, err := output.WritePairs(cfg.OutputPath, job.Name, final)
	if err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	logf("[%s] wrote results to %s", job.Name, outPath)
	return nil
}

// pluralize is a tiny helper to keep stage logs readable ("1 file" vs "5 files").
func pluralize(word string, n int) string {
	if n == 1 {
		return word
	}
	return word + "s"
}
