package framework_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ryanrico/mini-mapreduce-framework/internal/framework"
)

// echoMapper emits each whitespace-split token as (token, "1").
type echoMapper struct{}

func (echoMapper) Map(_, value string, emit func(k, v string)) {
	for _, tok := range strings.Fields(value) {
		emit(tok, "1")
	}
}

// countReducer reports the number of values per key.
type countReducer struct{}

func (countReducer) Reduce(key string, values []string, emit func(k, v string)) {
	emit(key, itoa(len(values)))
}

// itoa avoids pulling in strconv just for tests.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func TestRun_EndToEnd(t *testing.T) {
	dir := t.TempDir()
	inDir := filepath.Join(dir, "in")
	outDir := filepath.Join(dir, "out")
	if err := os.MkdirAll(inDir, 0o755); err != nil {
		t.Fatal(err)
	}
	body := "a b c\na b\nc c\n"
	if err := os.WriteFile(filepath.Join(inDir, "x.txt"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}

	var logbuf bytes.Buffer
	job := framework.Job{
		Name:    "echo",
		Mapper:  echoMapper{},
		Reducer: countReducer{},
	}
	if err := framework.Run(job, framework.Config{
		InputPath:  inDir,
		OutputPath: outDir,
		Logger:     &logbuf,
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(outDir, "part-00000.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	want := "a\t2\nb\t2\nc\t3\n"
	if string(got) != want {
		t.Fatalf("output mismatch\nwant: %q\n got: %q", want, string(got))
	}

	// Stage logs should mention every stage.
	logs := logbuf.String()
	for _, needle := range []string{"MAP stage", "SHUFFLE stage", "REDUCE stage"} {
		if !strings.Contains(logs, needle) {
			t.Errorf("missing stage log %q in:\n%s", needle, logs)
		}
	}
}

func TestRun_ErrorsOnEmptyInput(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "empty")
	if err := os.MkdirAll(in, 0o755); err != nil {
		t.Fatal(err)
	}
	err := framework.Run(framework.Job{
		Name: "x", Mapper: echoMapper{}, Reducer: countReducer{},
	}, framework.Config{InputPath: in, OutputPath: filepath.Join(dir, "out")})
	if err == nil {
		t.Fatal("expected error for empty input dir")
	}
}
