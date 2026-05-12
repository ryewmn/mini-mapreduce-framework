package jobs_test

import (
	"testing"

	"github.com/ryanrico/mini-mapreduce-framework/internal/jobs"
)

func TestLogStatsMapper_ParsesStatus(t *testing.T) {
	cases := []struct {
		name string
		line string
		want string
	}{
		{
			"combined log 200",
			`192.168.1.10 - - [10/May/2026:08:01:12 +0000] "GET /index.html HTTP/1.1" 200 1023 "-" "Mozilla/5.0"`,
			"200",
		},
		{
			"combined log 404",
			`10.0.0.1 - - [10/May/2026:08:01:12 +0000] "GET /missing HTTP/1.1" 404 154 "-" "curl/8.4.0"`,
			"404",
		},
		{
			"combined log 500",
			`10.0.0.2 - - [10/May/2026:08:01:34 +0000] "POST /api HTTP/1.1" 500 64 "-" "Mozilla/5.0"`,
			"500",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var got string
			jobs.LogStatsMapper{}.Map("access.log", c.line, func(k, _ string) { got = k })
			if got != c.want {
				t.Fatalf("want %q got %q", c.want, got)
			}
		})
	}
}

func TestLogStatsMapper_SkipsGarbage(t *testing.T) {
	var emitted bool
	jobs.LogStatsMapper{}.Map("", "not a log line", func(_, _ string) { emitted = true })
	if emitted {
		t.Fatal("expected no emit for garbage line")
	}
	jobs.LogStatsMapper{}.Map("", "", func(_, _ string) { emitted = true })
	if emitted {
		t.Fatal("expected no emit for empty line")
	}
}

func TestLogStatsReducer_CountsRequests(t *testing.T) {
	var k, v string
	jobs.LogStatsReducer{}.Reduce("200", []string{"1", "1", "1"}, func(kk, vv string) {
		k, v = kk, vv
	})
	if k != "200" || v != "3" {
		t.Fatalf("want (200,3) got (%s,%s)", k, v)
	}
}
