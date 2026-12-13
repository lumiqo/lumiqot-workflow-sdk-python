package main

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

// entry is one path the Worker's `git add --all` would publish under the artifact directory.
type entry struct {
	name    string // slash-separated, relative to the artifact directory
	path    string // local path
	regular bool   // a regular file (Git mode 100644 or 100755)
	lfs     bool   // .gitattributes selects the Git LFS filter, so Git stores a pointer
}

// collectEntries lists what would be committed. Inside a Git worktree it follows the index
// rules (`.gitignore`, tracked files, nested repositories, LFS attributes); otherwise it walks
// the filesystem. The boolean reports whether Git rules were applied.
func collectEntries(dir string) ([]entry, bool, error) {
	if entries, err := gitEntries(dir); err == nil {
		return entries, true, nil
	} else if !errors.Is(err, errNotWorktree) {
		return nil, false, err
	}
	entries, err := walkEntries(dir)
	return entries, false, err
}

var errNotWorktree = errors.New("not inside a Git worktree")

func gitEntries(dir string) ([]entry, error) {
	if _, err := exec.LookPath("git"); err != nil {
		return nil, errNotWorktree
	}
	inside, err := exec.Command("git", "-C", dir, "rev-parse", "--is-inside-work-tree").Output()
	if err != nil || strings.TrimSpace(string(inside)) != "true" {
		return nil, errNotWorktree
	}
	// Tracked paths (kept even when ignored) plus untracked, non-ignored paths. An untracked
	// nested repository is listed once with a trailing slash, as `git add` records a gitlink.
	listing, err := exec.Command("git", "-C", dir, "-c", "core.quotePath=false", "ls-files", "-z",
		"--cached", "--others", "--exclude-standard", "--", ".").Output()
	if err != nil {
		return nil, commandError("git ls-files", err)
	}
	seen := map[string]bool{}
	var entries []entry
	for _, name := range bytes.Split(listing, []byte{0}) {
		if len(name) == 0 || seen[string(name)] {
			continue
		}
		seen[string(name)] = true
		relative := strings.TrimSuffix(string(name), "/")
		local := filepath.Join(dir, filepath.FromSlash(relative))
		info, err := os.Lstat(local)
		if errors.Is(err, fs.ErrNotExist) {
			continue // A deleted tracked file: `git add --all` removes it.
		}
		if err != nil {
			return nil, err
		}
		switch {
		case strings.HasSuffix(string(name), "/"):
			entries = append(entries, entry{name: relative, path: local})
		case info.IsDir():
			if _, err := os.Lstat(filepath.Join(local, ".git")); err == nil {
				entries = append(entries, entry{name: relative, path: local}) // gitlink
			}
			// Otherwise a tracked path replaced by a directory; its files are listed separately.
		default:
			entries = append(entries, entry{name: relative, path: local, regular: info.Mode().IsRegular()})
		}
	}
	if err := markLFS(dir, entries); err != nil {
		return nil, err
	}
	sortEntries(entries)
	return entries, nil
}

func markLFS(dir string, entries []entry) error {
	var input bytes.Buffer
	for _, e := range entries {
		if e.regular {
			input.WriteString(e.name)
			input.WriteByte(0)
		}
	}
	if input.Len() == 0 {
		return nil
	}
	command := exec.Command("git", "-C", dir, "check-attr", "-z", "--stdin", "filter")
	command.Stdin = &input
	output, err := command.Output()
	if err != nil {
		return commandError("git check-attr", err)
	}
	lfs := map[string]bool{}
	fields := bytes.Split(output, []byte{0})
	for i := 0; i+2 < len(fields); i += 3 {
		if string(fields[i+2]) == "lfs" {
			lfs[string(fields[i])] = true
		}
	}
	for i := range entries {
		entries[i].lfs = lfs[entries[i].name]
	}
	return nil
}

func walkEntries(dir string) ([]entry, error) {
	var entries []entry
	err := filepath.WalkDir(dir, func(local string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if local == dir {
			return nil
		}
		relative, err := filepath.Rel(dir, local)
		if err != nil {
			return err
		}
		name := filepath.ToSlash(relative)
		if d.IsDir() {
			if _, err := os.Lstat(filepath.Join(local, ".git")); err == nil {
				entries = append(entries, entry{name: name, path: local}) // nested repository
				return fs.SkipDir
			}
			return nil
		}
		entries = append(entries, entry{name: name, path: local, regular: d.Type().IsRegular()})
		return nil
	})
	sortEntries(entries)
	return entries, err
}

// sortEntries uses `git ls-tree -r` order, which is byte order of full paths for blobs.
func sortEntries(entries []entry) {
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })
}

func commandError(name string, err error) error {
	var exit *exec.ExitError
	if errors.As(err, &exit) && len(exit.Stderr) > 0 {
		return errors.New(name + ": " + strings.TrimSpace(string(exit.Stderr)))
	}
	return errors.New(name + ": " + err.Error())
}
