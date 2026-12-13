package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

type contentSpec struct {
	text  *string
	bytes []byte
}

func (c *contentSpec) UnmarshalJSON(data []byte) error {
	var text string
	if json.Unmarshal(data, &text) == nil {
		c.bytes = []byte(text)
		return nil
	}
	var spec struct {
		Base64 *string `json:"base64"`
		Prefix string  `json:"prefix"`
		Repeat string  `json:"repeat"`
		Count  int     `json:"count"`
		Suffix string  `json:"suffix"`
	}
	if err := json.Unmarshal(data, &spec); err != nil {
		return err
	}
	if spec.Base64 != nil {
		decoded, err := base64.StdEncoding.DecodeString(*spec.Base64)
		c.bytes = decoded
		return err
	}
	c.bytes = []byte(spec.Prefix + strings.Repeat(spec.Repeat, spec.Count) + spec.Suffix)
	return nil
}

type conformanceCase struct {
	Name       string                 `json:"name"`
	Files      map[string]contentSpec `json:"files"`
	Error      *string                `json:"error"`
	Records    int                    `json:"records"`
	Definition *string                `json:"definition"`
	Symlinks   map[string]string      `json:"symlinks"`
	Executable []string               `json:"executable"`
	Nested     []string               `json:"nested_repositories"`
	RawNames   []struct {
		Name    string      `json:"name"`
		Content contentSpec `json:"content"`
	} `json:"raw_names"`
	GitOnly bool `json:"git_only"`
	LFS     bool `json:"requires_git_lfs"`
}

func loadCases(t *testing.T) (string, []conformanceCase) {
	data, err := os.ReadFile(filepath.Join("..", "conformance", "cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Default string            `json:"default_definition"`
		Cases   []conformanceCase `json:"cases"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	return file.Default, file.Cases
}

func gitCommand(t *testing.T, dir string, args ...string) {
	t.Helper()
	command := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=Test",
		"-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"}, args...)...)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, output)
	}
}

func writeCase(t *testing.T, dir string, c conformanceCase) {
	t.Helper()
	write := func(name string, data []byte) {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, spec := range c.Files {
		write(name, spec.bytes)
	}
	for _, name := range c.Executable {
		os.Chmod(filepath.Join(dir, name), 0o755)
	}
	for name, target := range c.Symlinks {
		os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o755)
		if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	for _, raw := range c.RawNames {
		name, _ := base64.StdEncoding.DecodeString(raw.Name)
		write(string(name), raw.Content.bytes)
	}
	for _, name := range c.Nested {
		nested := filepath.Join(dir, name)
		os.MkdirAll(nested, 0o755)
		gitCommand(t, nested, "init", "--quiet")
		gitCommand(t, nested, "commit", "--quiet", "--allow-empty", "-m", "nested")
	}
}

func TestConformance(t *testing.T) {
	defaultDefinition, cases := loadCases(t)
	_, gitErr := exec.LookPath("git")
	lfs := exec.Command("git", "config", "filter.lfs.clean").Run() == nil
	for _, c := range cases {
		for _, useGit := range []bool{true, false} {
			if (useGit && gitErr != nil) || (!useGit && c.GitOnly) || (c.LFS && !lfs) {
				continue
			}
			mode := map[bool]string{true: "git", false: "filesystem"}[useGit]
			t.Run(mode+"/"+c.Name, func(t *testing.T) {
				root := t.TempDir()
				if useGit {
					gitCommand(t, root, "init", "--quiet")
				}
				dir := filepath.Join(root, "results", "42")
				writeCase(t, dir, c)
				definition := filepath.Join(t.TempDir(), "workflow-results.yaml")
				text := defaultDefinition
				if c.Definition != nil {
					text = *c.Definition
				}
				os.WriteFile(definition, []byte(text), 0o644)

				report, err := Check(dir, definition)
				if err != nil {
					t.Fatal(err)
				}
				if report.Git != useGit {
					t.Fatalf("git mode = %v", report.Git)
				}
				if c.Error == nil {
					if !report.Valid || *report.Records != c.Records {
						t.Fatalf("want %d records, got %+v (%v)", c.Records, report, report.rejection)
					}
				} else if report.Valid || *report.Error != *c.Error {
					t.Fatalf("want %q, got %+v (%v)", *c.Error, report, report.rejection)
				}
			})
		}
	}
}

func TestTrackedIgnoredFileIsPublished(t *testing.T) {
	root := t.TempDir()
	gitCommand(t, root, "init", "--quiet")
	dir := filepath.Join(root, "results", "7")
	writeCase(t, dir, conformanceCase{Files: map[string]contentSpec{"results.jsonl": {bytes: []byte("1")}}})
	gitCommand(t, root, "add", "--all")
	os.WriteFile(filepath.Join(root, ".gitignore"), []byte("results.jsonl\n"), 0o644)
	if report, err := Check(dir, ""); err != nil || !report.Valid {
		t.Fatalf("got %+v, %v", report, err)
	}
}

func TestNestingDepthIsConservative(t *testing.T) {
	ok := strings.Repeat("[", maxNestingDepth) + strings.Repeat("]", maxNestingDepth)
	if _, rejection := parseRecords([]byte(ok), nil); rejection != nil {
		t.Fatal(rejection)
	}
	deep := "[" + ok + "]"
	if _, rejection := parseRecords([]byte(deep), nil); rejection == nil {
		t.Fatal("deep nesting accepted")
	}
}

func TestCommandLine(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "results.jsonl"), []byte("1\n"), 0o644)
	t.Setenv("LUMIQO_ARTIFACT_TYPE", "")
	t.Setenv("LUMIQO_ARTIFACT_DEFINITION", "")
	t.Setenv("LUMIQO_ARTIFACT_DIR", dir)
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	var report map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || report["valid"] != true || report["records"] != 1.0 {
		t.Fatalf("%s", stdout.String())
	}
	os.WriteFile(filepath.Join(dir, "results.jsonl"), []byte("\n"), 0o644)
	stdout.Reset()
	if code := run([]string{dir, "--no-definition"}, &stdout, &stderr); code != 1 ||
		!strings.Contains(stdout.String(), "REJECTED: invalid JSON record or attachment at results.jsonl line 1") {
		t.Fatalf("exit %d: %s", code, stdout.String())
	}
	t.Setenv("LUMIQO_ARTIFACT_TYPE", "report")
	if code := run(nil, &stdout, &stderr); code != 2 {
		t.Fatalf("exit %d for another artifact type", code)
	}
	if code := run([]string{filepath.Join(dir, "missing")}, &stdout, &stderr); code != 2 {
		t.Fatalf("exit %d for a missing directory", code)
	}
}
