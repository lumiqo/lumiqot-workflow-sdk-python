// Command workflow-results-check checks an unpublished lumiqot-workflow artifact
// directory with the same rules the SDK applies after the Worker publishes it.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const usage = `Usage: workflow-results-check [--json] [--definition FILE | --no-definition] [DIR]

Check a lumiqot-workflow child Issue's output before the Worker publishes it.
DIR defaults to $LUMIQO_ARTIFACT_DIR and FILE to $LUMIQO_ARTIFACT_DEFINITION.
The definition check is skipped when no definition is available.

Exit status: 0 the SDK would accept the output, 1 the SDK would reject it,
2 usage or I/O error.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("workflow-results-check", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() { fmt.Fprint(stderr, usage) }
	asJSON := flags.Bool("json", false, "print one JSON object")
	definition := flags.String("definition", "", "artifact definition file")
	noDefinition := flags.Bool("no-definition", false, "skip the definition check")
	// Accept flags after the directory as well.
	var positional []string
	for {
		if err := flags.Parse(args); err != nil {
			if err == flag.ErrHelp {
				return 0
			}
			return 2
		}
		if flags.NArg() == 0 {
			break
		}
		positional = append(positional, flags.Arg(0))
		args = flags.Args()[1:]
	}
	if len(positional) > 1 {
		fmt.Fprintln(stderr, "workflow-results-check: expected at most one directory")
		return 2
	}
	if kind := os.Getenv("LUMIQO_ARTIFACT_TYPE"); kind != "" && kind != artifactKind && len(positional) == 0 {
		fmt.Fprintf(stderr, "workflow-results-check: LUMIQO_ARTIFACT_TYPE is %q; this command checks %s output only\n", kind, artifactKind)
		return 2
	}
	dir := os.Getenv("LUMIQO_ARTIFACT_DIR")
	if len(positional) == 1 {
		dir = positional[0]
	}
	if dir == "" {
		fmt.Fprintln(stderr, "workflow-results-check: no directory given and LUMIQO_ARTIFACT_DIR is not set")
		return 2
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		fmt.Fprintf(stderr, "workflow-results-check: %s is not a directory\n", dir)
		return 2
	}
	if *noDefinition {
		*definition = ""
	} else if *definition == "" {
		*definition = os.Getenv("LUMIQO_ARTIFACT_DEFINITION")
	}

	report, err := Check(dir, *definition)
	if err != nil {
		fmt.Fprintf(stderr, "workflow-results-check: %v\n", err)
		return 2
	}
	if *asJSON {
		encoder := json.NewEncoder(stdout)
		encoder.SetEscapeHTML(false)
		encoder.Encode(report)
	} else {
		printReport(stdout, dir, report)
	}
	if !report.Valid {
		return 1
	}
	return 0
}

func printReport(w io.Writer, dir string, report *Report) {
	if absolute, err := filepath.Abs(dir); err == nil {
		dir = absolute
	}
	if report.Valid {
		fmt.Fprintf(w, "OK: %d record(s), %d attachment(s) in %s\n", *report.Records, len(report.Files), dir)
	} else {
		fmt.Fprintf(w, "REJECTED: %s\n  %s\n", *report.Error, *report.Detail)
	}
	if !report.Git {
		fmt.Fprintln(w, "note: not inside a Git worktree; .gitignore and Git LFS attributes were not applied")
	}
	if report.Definition == "skipped" {
		fmt.Fprintln(w, "note: definition check skipped")
	}
	fmt.Fprintln(w, "note: the commit, branch and pinned definition revision are checked only after publication")
}
