package jobs_test

import (
	"sort"
	"testing"

	"github.com/ryanrico/mini-mapreduce-framework/internal/jobs"
)

func TestWordCountMapper_TokenizesAndLowercases(t *testing.T) {
	var got []string
	emit := func(k, v string) {
		if v != "1" {
			t.Fatalf("expected value \"1\", got %q", v)
		}
		got = append(got, k)
	}
	jobs.WordCountMapper{}.Map("f.txt", "Hello, hello! World.", emit)
	sort.Strings(got)
	want := []string{"hello", "hello", "world"}
	if len(got) != len(want) {
		t.Fatalf("token count mismatch: want %v got %v", want, got)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("token[%d]: want %q got %q", i, want[i], got[i])
		}
	}
}

func TestWordCountReducer_SumsCounts(t *testing.T) {
	var key, val string
	jobs.WordCountReducer{}.Reduce("foo", []string{"1", "1", "1", "1"}, func(k, v string) {
		key, val = k, v
	})
	if key != "foo" {
		t.Errorf("key: want %q got %q", "foo", key)
	}
	if val != "4" {
		t.Errorf("val: want %q got %q", "4", val)
	}
}

func TestWordCountReducer_IgnoresGarbage(t *testing.T) {
	var val string
	jobs.WordCountReducer{}.Reduce("foo", []string{"1", "two", "1"}, func(_, v string) {
		val = v
	})
	if val != "2" {
		t.Errorf("expected 2 (garbage skipped), got %q", val)
	}
}
