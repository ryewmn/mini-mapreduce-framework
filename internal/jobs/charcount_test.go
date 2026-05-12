package jobs_test

import (
	"sort"
	"testing"

	"github.com/ryanrico/mini-mapreduce-framework/internal/jobs"
)

func TestCharCountMapper_LowercasesAndSkipsWhitespace(t *testing.T) {
	var got []string
	jobs.CharCountMapper{}.Map("f.txt", "Ab C", func(k, _ string) {
		got = append(got, k)
	})
	sort.Strings(got)
	want := []string{"a", "b", "c"}
	if len(got) != len(want) {
		t.Fatalf("emit count: want %v got %v", want, got)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("token[%d]: want %q got %q", i, want[i], got[i])
		}
	}
}

func TestCharCountMapper_HandlesUnicode(t *testing.T) {
	var got []string
	jobs.CharCountMapper{}.Map("", "café", func(k, _ string) {
		got = append(got, k)
	})
	if len(got) != 4 {
		t.Fatalf("expected 4 runes, got %v", got)
	}
}

func TestCharCountReducer_CountsValues(t *testing.T) {
	var k, v string
	jobs.CharCountReducer{}.Reduce("a", []string{"1", "1", "1"}, func(kk, vv string) {
		k, v = kk, vv
	})
	if k != "a" || v != "3" {
		t.Fatalf("want (a,3), got (%s,%s)", k, v)
	}
}
