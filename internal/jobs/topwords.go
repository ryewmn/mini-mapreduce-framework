package jobs

import (
	"sort"
	"strconv"

	"github.com/ryanrico/mini-mapreduce-framework/internal/framework"
	"github.com/ryanrico/mini-mapreduce-framework/internal/shuffle"
)

// topNPost sorts the reducer output by descending count and keeps the
// first N. Implemented as a PostProcessor so the map+reduce phases stay
// identical to plain wordcount.
type topNPost struct{ n int }

func (t topNPost) PostProcess(pairs []shuffle.Pair) []shuffle.Pair {
	sort.SliceStable(pairs, func(i, j int) bool {
		ci, _ := strconv.Atoi(pairs[i].Value)
		cj, _ := strconv.Atoi(pairs[j].Value)
		if ci != cj {
			return ci > cj
		}
		return pairs[i].Key < pairs[j].Key
	})
	if t.n > 0 && len(pairs) > t.n {
		pairs = pairs[:t.n]
	}
	return pairs
}

func init() {
	register("topwords", "Word count then return the top N words (use --n)",
		func(opts Options) framework.Job {
			n := opts.TopN
			if n <= 0 {
				n = 10
			}
			return framework.Job{
				Name:    "topwords",
				Mapper:  WordCountMapper{},
				Reducer: WordCountReducer{},
				Post:    topNPost{n: n},
			}
		})
}
