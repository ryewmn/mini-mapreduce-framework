# Architecture

This document describes how the mini MapReduce framework is wired
together. The goal is to make the concept of MapReduce concrete by
implementing a stripped-down, single-process version that you can read
end to end in a coffee break.

## Pipeline overview

```
            +-----------------+
  files --> |  INPUT (split)  | --> lines
            +-----------------+
                     |
                     v
            +-----------------+
            |      MAP        |   line -> emit(k, v) ...
            +-----------------+
                     |
                     v intermediate (k, v) pairs
            +-----------------+
            | SHUFFLE / SORT  |   group by key, sort keys
            +-----------------+
                     |
                     v
            +-----------------+
            |     REDUCE      |   key, values -> emit(k, v)
            +-----------------+
                     |
                     v final (k, v) pairs
            +-----------------+
            |     OUTPUT      |   write part-00000.tsv
            +-----------------+
```

Each stage is a separate package so it can be read and reasoned about
in isolation:

| Stage    | Package                            | Responsibility                                            |
| -------- | ---------------------------------- | --------------------------------------------------------- |
| INPUT    | `internal/input`                   | Enumerate files in a directory and stream lines           |
| MAP      | `internal/framework` + user mapper | Call the user's `Mapper.Map` for each line, collect pairs |
| SHUFFLE  | `internal/shuffle`                 | Group intermediate values by key                          |
| SORT     | `internal/framework`               | Sort the keys (the framework, not the shuffle package)    |
| REDUCE   | `internal/framework` + user reducer| Call `Reducer.Reduce` once per key, in sorted order       |
| OUTPUT   | `internal/output`                  | Write final pairs as TSV to `<outdir>/part-00000.tsv`     |

## Why such a tiny framework?

A real MapReduce system (Hadoop, MapReduce-the-paper, Spark's RDD
engine) has to solve a wall of problems we ignore: shipping code to
worker nodes, partitioning intermediate output across reducers,
spilling to disk when memory is tight, recovering from node failures,
combiner stages, speculative execution, etc.

For learning, none of that is on the critical path. The two ideas you
actually need to internalise are:

1. **Map turns one record into many small records.**
2. **Reduce groups records by key and folds them.**

Everything else is plumbing. This project gives you the cleanest
possible plumbing on top of those two ideas.

## Data types

```go
type Mapper interface {
    Map(key, value string, emit func(k, v string))
}

type Reducer interface {
    Reduce(key string, values []string, emit func(k, v string))
}

type Job struct {
    Name    string
    Mapper  Mapper
    Reducer Reducer
    Post    PostProcessor // optional
}
```

The `emit` callback is the simplest way to model "produce zero or more
output records" without requiring channels or slices. It's also the
shape Google's original MapReduce paper used.

## PostProcessor (small twist)

`PostProcessor` runs after reduce and before output. Only `topwords`
uses it: it sorts results by count and keeps the first N. A "real"
MapReduce would either chain a second job or stream the entire output
through a custom partitioner. For a teaching repo, an explicit post
step is much easier to follow.

## Stage logging

Every stage prints a line to the configured logger:

```
[wordcount] MAP stage starting (2 files)
[wordcount] MAP stage emitted 89 pairs from 12 lines
[wordcount] SHUFFLE stage: 64 keys
[wordcount] REDUCE stage: 64 output pairs
[wordcount] wrote results to output/wordcount/part-00000.tsv
```

This makes the pipeline visible at runtime which is half the point of
the exercise.

## What this framework deliberately does NOT do

- **No partitioning** - everything goes to a single reducer.
- **No on-disk spilling** - all intermediate state lives in a Go slice.
- **No fault tolerance** - if the process dies you re-run.
- **No network** - everything is local files.
- **No combiner stage** - identity transform only.

The `Future Improvements` section of the README sketches what it would
take to add each of these.
