// Package output writes final reducer pairs to disk.
package output

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"

	"github.com/ryanrico/mini-mapreduce-framework/internal/shuffle"
)

// WritePairs writes pairs as tab-separated key/value lines into
// <dir>/part-00000.tsv. The directory is created if missing. The returned
// path is the file that was written.
//
// A single output file keeps the toy simple - a real framework would write
// one file per reducer partition.
func WritePairs(dir, jobName string, pairs []shuffle.Pair) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(dir, "part-00000.tsv")
	f, err := os.Create(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	w := bufio.NewWriter(f)
	for _, p := range pairs {
		if _, err := fmt.Fprintf(w, "%s\t%s\n", p.Key, p.Value); err != nil {
			return "", err
		}
	}
	if err := w.Flush(); err != nil {
		return "", err
	}
	return path, nil
}
