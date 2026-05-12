package jobs

import (
	"strconv"
	"strings"
	"unicode"

	"github.com/ryanrico/mini-mapreduce-framework/internal/framework"
)

// CharCountMapper emits (char, "1") for every non-whitespace rune,
// lowercased so 'A' and 'a' collapse to the same key.
type CharCountMapper struct{}

func (CharCountMapper) Map(_, value string, emit func(k, v string)) {
	for _, r := range value {
		if unicode.IsSpace(r) {
			continue
		}
		emit(strings.ToLower(string(r)), "1")
	}
}

// CharCountReducer reuses the same sum-of-ones logic as wordcount.
type CharCountReducer struct{}

func (CharCountReducer) Reduce(key string, values []string, emit func(k, v string)) {
	emit(key, strconv.Itoa(len(values)))
}

func init() {
	register("charcount", "Count occurrences of each non-whitespace character (case-insensitive)",
		func(_ Options) framework.Job {
			return framework.Job{
				Name:    "charcount",
				Mapper:  CharCountMapper{},
				Reducer: CharCountReducer{},
			}
		})
}
