// Package input handles enumerating input files and reading them line by line.
package input

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// ListFiles returns a sorted slice of regular files under path.
// If path is itself a regular file it is returned as a single-element slice.
// Subdirectories are not recursed into - one level is enough for this toy.
func ListFiles(path string) ([]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return []string{path}, nil
	}

	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		// Skip hidden files (e.g. .DS_Store) - they're rarely real data.
		if len(e.Name()) > 0 && e.Name()[0] == '.' {
			continue
		}
		files = append(files, filepath.Join(path, e.Name()))
	}
	sort.Strings(files)
	return files, nil
}

// ReadLines opens path and invokes fn for each line (newline stripped).
// Empty lines are still passed through - it's the Mapper's job to decide.
func ReadLines(path string, fn func(line string)) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	// Bump the buffer so we can handle longer log lines without surprise.
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		fn(scanner.Text())
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("scan %s: %w", path, err)
	}
	return nil
}
