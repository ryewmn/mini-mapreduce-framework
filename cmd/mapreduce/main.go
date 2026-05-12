// Command mapreduce is the CLI entry point for the mini MapReduce framework.
//
// Usage:
//
//	mapreduce run <job> --input <dir> --output <dir> [--n N]
//	mapreduce list
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/ryanrico/mini-mapreduce-framework/internal/framework"
	"github.com/ryanrico/mini-mapreduce-framework/internal/jobs"
)

func main() {
	if len(os.Args) < 2 {
		usage(os.Stderr)
		os.Exit(2)
	}

	switch os.Args[1] {
	case "run":
		if err := runCmd(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
	case "list":
		listCmd()
	case "-h", "--help", "help":
		usage(os.Stdout)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage(os.Stderr)
		os.Exit(2)
	}
}

func runCmd(args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("missing job name; try `mapreduce list`")
	}
	job := args[0]

	fs := flag.NewFlagSet("run "+job, flag.ContinueOnError)
	input := fs.String("input", "", "input file or directory (required)")
	output := fs.String("output", "", "output directory (required)")
	topN := fs.Int("n", 10, "top-N parameter (used by topwords)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if *input == "" || *output == "" {
		return fmt.Errorf("--input and --output are required")
	}

	j, err := jobs.Get(job, jobs.Options{TopN: *topN})
	if err != nil {
		return err
	}

	return framework.Run(j, framework.Config{
		InputPath:  *input,
		OutputPath: *output,
		Logger:     os.Stdout,
	})
}

func listCmd() {
	fmt.Println("Available jobs:")
	for _, j := range jobs.List() {
		fmt.Printf("  %-12s %s\n", j.Name, j.Description)
	}
}

func usage(w *os.File) {
	fmt.Fprintln(w, `mapreduce - tiny local MapReduce framework

Usage:
  mapreduce run <job> --input <path> --output <dir> [--n N]
  mapreduce list
  mapreduce help

Examples:
  mapreduce run wordcount   --input ./data/books --output ./output/wordcount
  mapreduce run charcount   --input ./data/text  --output ./output/charcount
  mapreduce run topwords    --input ./data/books --output ./output/topwords --n 10
  mapreduce run logstats    --input ./data/logs  --output ./output/logstats
  mapreduce run ordertotals --input ./data/orders --output ./output/ordertotals`)
}
