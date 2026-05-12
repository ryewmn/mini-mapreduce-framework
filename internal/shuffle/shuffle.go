// Package shuffle groups intermediate (key, value) pairs by key.
//
// In a real distributed MapReduce the shuffle stage is the networked phase
// that moves Mapper output to the Reducers that own each key. Locally it
// reduces to a hash-map group-by plus a sort of the keys.
package shuffle

// Pair is a single (key, value) tuple flowing through the pipeline.
type Pair struct {
	Key   string
	Value string
}

// GroupByKey collects values that share a key into a single slice.
// The returned map's values preserve insertion order per key, which keeps
// reducer behaviour deterministic when paired with a sorted key iteration.
func GroupByKey(pairs []Pair) map[string][]string {
	groups := make(map[string][]string)
	for _, p := range pairs {
		groups[p.Key] = append(groups[p.Key], p.Value)
	}
	return groups
}
