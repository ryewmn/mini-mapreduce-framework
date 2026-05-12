package jobs

import (
	"strconv"
	"strings"
	"unicode"

	"github.com/ryanrico/mini-mapreduce-framework/internal/framework"
)

// WordCountMapper splits each line into words and emits (word, "1").
type WordCountMapper struct{}

func (WordCountMapper) Map(_, value string, emit func(k, v string)) {
	// Split on any non-letter/digit rune and lowercase the result.
	fields := strings.FieldsFunc(value, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	for _, w := range fields {
		w = strings.ToLower(w)
		if w == "" {
			continue
		}
		emit(w, "1")
	}
}

// WordCountReducer sums the "1"s for each word.
type WordCountReducer struct{}

func (WordCountReducer) Reduce(key string, values []string, emit func(k, v string)) {
	sum := 0
	for _, v := range values {
		n, err := strconv.Atoi(v)
		if err != nil {
			continue
		}
		sum += n
	}
	emit(key, strconv.Itoa(sum))
}

func init() {
	register("wordcount", "Count occurrences of each word across input files",
		func(_ Options) framework.Job {
			return framework.Job{
				Name:    "wordcount",
				Mapper:  WordCountMapper{},
				Reducer: WordCountReducer{},
			}
		})
}
