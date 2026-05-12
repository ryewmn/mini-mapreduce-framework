package shuffle_test

import (
	"reflect"
	"sort"
	"testing"

	"github.com/ryanrico/mini-mapreduce-framework/internal/shuffle"
)

func TestGroupByKey_GroupsValues(t *testing.T) {
	pairs := []shuffle.Pair{
		{Key: "a", Value: "1"},
		{Key: "b", Value: "2"},
		{Key: "a", Value: "3"},
		{Key: "c", Value: "4"},
		{Key: "b", Value: "5"},
	}
	got := shuffle.GroupByKey(pairs)
	want := map[string][]string{
		"a": {"1", "3"},
		"b": {"2", "5"},
		"c": {"4"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("GroupByKey mismatch\nwant: %v\n got: %v", want, got)
	}
}

func TestGroupByKey_Empty(t *testing.T) {
	got := shuffle.GroupByKey(nil)
	if len(got) != 0 {
		t.Fatalf("expected empty map, got %v", got)
	}
}

func TestGroupByKey_PreservesInsertionOrderPerKey(t *testing.T) {
	pairs := []shuffle.Pair{
		{Key: "k", Value: "first"},
		{Key: "k", Value: "second"},
		{Key: "k", Value: "third"},
	}
	got := shuffle.GroupByKey(pairs)
	if !reflect.DeepEqual(got["k"], []string{"first", "second", "third"}) {
		t.Fatalf("insertion order not preserved: %v", got["k"])
	}
}

func TestGroupByKey_DeterministicAfterKeySort(t *testing.T) {
	// Re-grouping with mixed insertion order, then sorting keys, must give
	// the same key set regardless of how we read map iteration order.
	pairs := []shuffle.Pair{
		{Key: "z", Value: "1"},
		{Key: "a", Value: "1"},
		{Key: "m", Value: "1"},
	}
	got := shuffle.GroupByKey(pairs)
	keys := make([]string, 0, len(got))
	for k := range got {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if !reflect.DeepEqual(keys, []string{"a", "m", "z"}) {
		t.Fatalf("unexpected keys: %v", keys)
	}
}
