# mini-mapreduce-framework

A tiny, single-process MapReduce framework written in Go for learning
purposes. It ships with five example jobs (wordcount, charcount,
topwords, logstats, ordertotals) and a CLI to run them.

It is intentionally *not* distributed and intentionally *not* a
Hadoop wrapper. The point is to make the MapReduce idea click by
showing the whole pipeline in a few hundred lines of readable Go.

## What is MapReduce?

MapReduce is a programming model popularised by Google in the early
2000s for processing huge piles of data on clusters of cheap machines.
You write two small functions:

- A **map** function that takes one input record and emits zero or
  more `(key, value)` pairs.
- A **reduce** function that takes a key and the list of all values
  emitted for that key, and produces a final output.

The framework does the un-glamorous middle bit ("shuffle"): it
collects every emitted pair, groups them by key, sorts the keys, and
hands each group to your reducer. That middle bit is where the magic
of being able to scale out across thousands of machines lives - but
the *concept* you have to learn is just "map then group then reduce".

**Concrete example - word count:**

Input file `book1.txt`:

```
The fox runs. The dog barks.
```

After the map phase emits one `(word, 1)` pair per word:

```
("the", 1) ("fox", 1) ("runs", 1) ("the", 1) ("dog", 1) ("barks", 1)
```

After shuffle groups by key:

```
"the"   -> [1, 1]
"fox"   -> [1]
"runs"  -> [1]
"dog"   -> [1]
"barks" -> [1]
```

After reduce sums each group:

```
the     2
fox     1
runs    1
dog     1
barks   1
```

That is the entire idea. The framework in this repo executes exactly
those four stages, in order, on your local filesystem.

## How this project works

See [`docs/architecture.md`](docs/architecture.md) for the full
walkthrough. Short version: each stage lives in its own small package
(`input`, `framework`, `shuffle`, `output`), and the `jobs` package
contains the five built-in Mapper/Reducer pairs.

## Project layout

```
cmd/mapreduce/        # CLI entry point (run / list / help)
internal/framework/   # Engine: Run(), Mapper/Reducer interfaces, stages
internal/input/       # File enumeration + line-by-line reader
internal/shuffle/     # GroupByKey on intermediate (k, v) pairs
internal/output/      # TSV writer (part-00000.tsv)
internal/jobs/        # 5 built-in jobs + small registry
data/                 # Sample inputs for each job
docs/architecture.md  # Pipeline walkthrough
output/               # Default destination for job runs (gitignored)
```

## Architecture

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

## Build

```bash
go build ./...
go build -o mapreduce ./cmd/mapreduce
```

## CLI usage

```bash
mapreduce run wordcount   --input ./data/books  --output ./output/wordcount
mapreduce run charcount   --input ./data/text   --output ./output/charcount
mapreduce run topwords    --input ./data/books  --output ./output/topwords --n 10
mapreduce run logstats    --input ./data/logs   --output ./output/logstats
mapreduce run ordertotals --input ./data/orders --output ./output/ordertotals
mapreduce list
mapreduce help
```

Output is always written to `<output>/part-00000.tsv` as
tab-separated `key<TAB>value` lines.

## Example jobs

| Job           | What it does                                                                 |
| ------------- | ---------------------------------------------------------------------------- |
| `wordcount`   | Count occurrences of each word across input files.                           |
| `charcount`   | Count occurrences of each character, case-insensitive, ignoring whitespace.  |
| `topwords`    | Word count then keep the top N (use `--n`).                                  |
| `logstats`    | Count Apache/Nginx access-log requests grouped by HTTP status code.          |
| `ordertotals` | Sum the `amount` column per `customer_id` from a CSV of orders.              |

## Sample input/output

`data/orders/orders.csv` (first few rows):

```
customer_id,order_id,amount
C001,O1001,49.99
C002,O1002,12.50
C001,O1003,8.00
...
```

After `mapreduce run ordertotals --input ./data/orders --output ./output/ordertotals`,
the file `output/ordertotals/part-00000.tsv` contains:

```
C001    177.43
C002    106.55
C003    234.01
C004    386.84
C005    525.50
```

(values are tab-separated; keys are sorted alphabetically because
that's the framework-imposed order on reducer input.)

`data/logs/access.log` after `mapreduce run logstats`:

```
200     15
301     3
404     4
500     3
```

## How to add a new MapReduce job

1. **Implement a Mapper.** Create a struct in `internal/jobs/` with a
   `Map(key, value string, emit func(k, v string))` method. The `key`
   is the source filename; `value` is one line of input.
2. **Implement a Reducer.** Same package, struct with a
   `Reduce(key string, values []string, emit func(k, v string))`
   method.
3. **Register the job.** In an `init()` function call:
   ```go
   register("myjob", "what it does", func(_ Options) framework.Job {
       return framework.Job{
           Name:    "myjob",
           Mapper:  MyMapper{},
           Reducer: MyReducer{},
       }
   })
   ```
4. **(Optional) Add a flag.** If your job needs CLI input, extend
   `jobs.Options` and read the flag in `cmd/mapreduce/main.go`.
5. **Run it.** `mapreduce run myjob --input ... --output ...`

No central switch statement, no plugin loader. The `init()` in your
new file is the entire wiring.

## Tests

```bash
go test ./... -count=1
```

Coverage focuses on the bits with non-trivial logic: the engine
end-to-end (`internal/framework`), shuffle correctness
(`internal/shuffle`), and the wordcount + logstats parsers
(`internal/jobs`).

## Future Improvements

- **Disk-backed intermediate storage** - spill the post-map buffer to
  disk in chunks, then mergesort during shuffle, so the framework
  stops being limited by RAM.
- **Multi-machine execution via gRPC** - split inputs across worker
  nodes, ship Mappers/Reducers as plugins (or just register them
  cluster-wide), and have a coordinator drive the pipeline.
- **Fault tolerance** - re-execute failed map/reduce tasks on
  surviving workers, checkpoint intermediate output to durable
  storage.
- **Combiner stage** - run a local reducer on map output before
  shuffle, so we ship less data across the (eventual) network.
- **Partitioned output** - one file per reducer instead of a single
  `part-00000.tsv`, with a configurable partitioner function.
- **Parallel map across files** - the engine could fan out map calls
  across goroutines bounded by `GOMAXPROCS`.

## License

MIT - see [LICENSE](LICENSE).
