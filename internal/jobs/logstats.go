package jobs

import (
	"strconv"
	"strings"

	"github.com/ryanrico/mini-mapreduce-framework/internal/framework"
)

// LogStatsMapper parses the HTTP status code from an Apache/Nginx combined
// log line and emits (status, "1"). Lines that don't parse are skipped.
//
// Expected format (combined):
//
//	IP - - [date] "METHOD /path HTTP/1.1" STATUS BYTES "ref" "ua"
//
// We grab the field that follows the closing quote of the request string.
type LogStatsMapper struct{}

func (LogStatsMapper) Map(_, line string, emit func(k, v string)) {
	status, ok := parseStatus(line)
	if !ok {
		return
	}
	emit(status, "1")
}

// parseStatus is split out so it can be unit-tested directly.
func parseStatus(line string) (string, bool) {
	// Find the quoted request: "GET /path HTTP/1.1"
	first := strings.IndexByte(line, '"')
	if first < 0 {
		return "", false
	}
	rest := line[first+1:]
	closing := strings.IndexByte(rest, '"')
	if closing < 0 {
		return "", false
	}
	// Skip whitespace immediately after the closing quote.
	after := strings.TrimLeft(rest[closing+1:], " \t")
	if after == "" {
		return "", false
	}
	// Status is the first whitespace-delimited field.
	end := strings.IndexAny(after, " \t")
	if end < 0 {
		end = len(after)
	}
	status := after[:end]
	if _, err := strconv.Atoi(status); err != nil {
		return "", false
	}
	return status, true
}

// LogStatsReducer counts the emissions per status code.
type LogStatsReducer struct{}

func (LogStatsReducer) Reduce(key string, values []string, emit func(k, v string)) {
	emit(key, strconv.Itoa(len(values)))
}

func init() {
	register("logstats", "Count HTTP requests grouped by status code",
		func(_ Options) framework.Job {
			return framework.Job{
				Name:    "logstats",
				Mapper:  LogStatsMapper{},
				Reducer: LogStatsReducer{},
			}
		})
}
