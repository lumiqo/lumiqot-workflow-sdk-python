package main

import (
	"fmt"
	"io"
	"os"
	"sort"
	"unicode/utf8"
)

// Report is the outcome of checking one artifact directory.
type Report struct {
	Valid      bool       `json:"valid"`
	Error      *string    `json:"error"`
	Detail     *string    `json:"detail"`
	Records    *int       `json:"records"`
	Files      []string   `json:"files"`
	Git        bool       `json:"git"`
	Definition string     `json:"definition"`
	rejection  *Rejection `json:"-"`
}

// Check mirrors services.Gitea.verify for a local, unpublished artifact directory.
// definition may be empty to skip the definition check.
func Check(dir, definition string) (*Report, error) {
	entries, git, err := collectEntries(dir)
	if err != nil {
		return nil, err
	}
	report := &Report{Git: git, Definition: "skipped", Files: []string{}}
	if definition != "" {
		report.Definition = "checked"
	}
	count, files, rejection, err := checkEntries(entries)
	if err != nil {
		return nil, err
	}
	if rejection == nil && definition != "" {
		data, err := os.ReadFile(definition)
		if err != nil {
			return nil, err
		}
		rejection = validateDefinition(data)
	}
	if rejection != nil {
		report.rejection = rejection
		report.Error, report.Detail = &rejection.Message, &rejection.Detail
		return report, nil
	}
	report.Valid, report.Records, report.Files = true, &count, files
	return report, nil
}

func checkEntries(entries []entry) (int, []string, *Rejection, error) {
	available := map[string]bool{}
	byName := map[string]entry{}
	for _, e := range entries {
		if !utf8.ValidString(e.name) {
			return 0, nil, reject("non-UTF-8 Git path", "%q is not a UTF-8 file name", e.name), nil
		}
		if !e.regular {
			return 0, nil, reject("artifact tree contains a non-regular entry",
				"%s is not a regular file (symlink, nested repository or special file)", e.name), nil
		}
		if !validRelativePath(e.name) {
			return 0, nil, reject("invalid artifact path", "unsafe file name %q", e.name), nil
		}
		available[e.name] = true
		byName[e.name] = e
	}
	results, ok := byName[resultsPath]
	if !ok {
		return 0, nil, reject("missing results.jsonl",
			"write results.jsonl (a zero-byte file means zero results); ignored files are not published"), nil
	}
	content, size, err := blob(results)
	if err != nil {
		return 0, nil, nil, err
	}
	if size > maxArtifactReadBytes {
		return 0, nil, reject("results.jsonl exceeds 8 MiB", "results.jsonl is %d bytes", size), nil
	}
	records, rejection := parseRecords(content, available)
	if rejection != nil {
		if results.lfs {
			rejection.Detail += " (.gitattributes stores results.jsonl as a Git LFS pointer)"
		}
		return 0, nil, rejection, nil
	}
	referenced := map[string]bool{}
	for _, r := range records {
		for _, name := range r.Files {
			referenced[name] = true
		}
	}
	names := make([]string, 0, len(referenced))
	for name := range referenced {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		content, size, err := blob(byName[name])
		if err != nil {
			return 0, nil, nil, err
		}
		if size <= lfsPointerMaxBytes && len(content) >= len(lfsPointer) && string(content[:len(lfsPointer)]) == lfsPointer {
			return 0, nil, reject("Git LFS pointer requires materialization", "%s is a Git LFS pointer", name), nil
		}
	}
	return len(records), names, nil, nil
}

// blob returns what Git would store: an LFS pointer for LFS-filtered files.
// Content is read only up to what the checks need.
func blob(e entry) ([]byte, int64, error) {
	info, err := os.Stat(e.path)
	if err != nil {
		return nil, 0, err
	}
	if e.lfs {
		pointer := fmt.Sprintf("%soid sha256:%064d\nsize %d\n", lfsPointer, 0, info.Size())
		return []byte(pointer), int64(len(pointer)), nil
	}
	limit := int64(maxArtifactReadBytes)
	if e.name != resultsPath {
		limit = lfsPointerMaxBytes
	}
	file, err := os.Open(e.path)
	if err != nil {
		return nil, 0, err
	}
	defer file.Close()
	content, err := io.ReadAll(io.LimitReader(file, limit+1))
	return content, info.Size(), err
}
