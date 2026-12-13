package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// These mirror lumiqot_workflow.model and lumiqot_workflow.services.
const (
	resultsPath          = "results.jsonl"
	maxArtifactReadBytes = 8 * 1024 * 1024
	lfsPointer           = "version https://git-lfs.github.com/spec/v1\n"
	lfsPointerMaxBytes   = 1024
	// CPython rejects int literals with more digits (sys.int_info.default_max_str_digits).
	maxIntDigits = 4300
	// CPython raises RecursionError on deep nesting at a version-dependent depth
	// (about 980 on 3.11, about 10000 on 3.12+). Use a bound every supported version accepts.
	maxNestingDepth = 900
)

// Rejection is a permanent verification failure. Message is the exact text the SDK
// reports as the Rejected error (and TurnResult.artifact_error); Detail is a local hint.
type Rejection struct {
	Message string
	Detail  string
}

func (r *Rejection) Error() string { return r.Message }

func reject(message, format string, args ...any) *Rejection {
	return &Rejection{Message: message, Detail: fmt.Sprintf(format, args...)}
}

// record mirrors lumiqot_workflow.Record without the parsed value.
type record struct {
	Line  int      `json:"line"`
	Files []string `json:"files"`
}

// validRelativePath mirrors model.relative_path.
func validRelativePath(value string) bool {
	if value == "" || strings.Contains(value, `\`) || strings.HasPrefix(value, "/") {
		return false
	}
	for _, character := range value {
		if character < 32 || character == 127 {
			return false
		}
	}
	// PurePosixPath(value).as_posix() == value rejects empty and "." parts.
	for _, part := range strings.Split(value, "/") {
		if part == "" || part == "." || part == ".." || strings.ToLower(part) == ".git" {
			return false
		}
	}
	return true
}

// parseRecords mirrors model.parse_records. available holds the artifact's file names.
func parseRecords(content []byte, available map[string]bool) ([]record, *Rejection) {
	if !utf8.Valid(content) {
		return nil, reject("results.jsonl is not UTF-8", "the file contains invalid UTF-8 bytes")
	}
	lines := strings.Split(string(content), "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	records := make([]record, 0, len(lines))
	for index, text := range lines {
		line := index + 1
		files, detail := parseLine(text, available)
		if detail != "" {
			return nil, reject(fmt.Sprintf("invalid JSON record or attachment at results.jsonl line %d", line),
				"line %d: %s", line, detail)
		}
		records = append(records, record{Line: line, Files: files})
	}
	return records, nil
}

func parseLine(text string, available map[string]bool) ([]string, string) {
	if text == "" || strings.Trim(text, " \t\r") == "" {
		return nil, "blank line (zero results must be a zero-byte file)"
	}
	if strings.HasPrefix(text, "\uFEFF") {
		return nil, "line starts with a UTF-8 byte order mark"
	}
	data := []byte(text)
	if !json.Valid(data) {
		return nil, "not exactly one JSON value"
	}
	if detail := checkTokens(data); detail != "" {
		return nil, detail
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(data, &object) != nil || object == nil {
		return []string{}, "" // Not an object: no attachment references.
	}
	raw, ok := object["files"] // Last duplicate wins, as in Python.
	if !ok {
		return []string{}, ""
	}
	var items []json.RawMessage
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) || json.Unmarshal(raw, &items) != nil {
		return nil, `"files" must be an array`
	}
	files := make([]string, 0, len(items))
	for _, item := range items {
		name, ok := pythonString(item)
		if !ok {
			return nil, fmt.Sprintf(`"files" entry %s is not a string`, item)
		}
		if !validRelativePath(name) {
			return nil, fmt.Sprintf("unsafe attachment path %q", name)
		}
		if !strings.HasPrefix(name, "files/") {
			return nil, fmt.Sprintf("attachment %q is not under files/", name)
		}
		if !available[name] {
			return nil, fmt.Sprintf("attachment %q is missing from the artifact", name)
		}
		files = append(files, name)
	}
	return files, ""
}

// checkTokens enforces the Python limits json.Valid does not: finite floats,
// int digit limits and recursion depth.
func checkTokens(data []byte) string {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	depth := 0
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return ""
		}
		if err != nil {
			return "not exactly one JSON value"
		}
		switch value := token.(type) {
		case json.Delim:
			if value == '[' || value == '{' {
				depth++
				if depth > maxNestingDepth {
					return fmt.Sprintf("nesting deeper than %d levels (the SDK's limit depends on its Python version)", maxNestingDepth)
				}
			} else {
				depth--
			}
		case json.Number:
			text := string(value)
			if strings.ContainsAny(text, ".eE") {
				if _, err := strconv.ParseFloat(text, 64); err != nil {
					return fmt.Sprintf("number %s is outside the supported floating point range", text)
				}
			} else if len(strings.TrimPrefix(text, "-")) > maxIntDigits {
				return fmt.Sprintf("integer has more than %d digits", maxIntDigits)
			}
		}
	}
}

// pythonString decodes a JSON string as Python does, reporting false for non-strings
// and for unpaired surrogate escapes (Python keeps them; they can never name a file).
func pythonString(raw json.RawMessage) (string, bool) {
	text := strings.TrimSpace(string(raw))
	if len(text) < 2 || text[0] != '"' {
		return "", false
	}
	body := text[1 : len(text)-1]
	var builder strings.Builder
	for i := 0; i < len(body); {
		if body[i] != '\\' {
			character, size := utf8.DecodeRuneInString(body[i:])
			builder.WriteRune(character)
			i += size
			continue
		}
		escape := body[i+1]
		if escape != 'u' {
			builder.WriteByte(map[byte]byte{'"': '"', '\\': '\\', '/': '/', 'b': '\b', 'f': '\f', 'n': '\n', 'r': '\r', 't': '\t'}[escape])
			i += 2
			continue
		}
		code, _ := strconv.ParseUint(body[i+2:i+6], 16, 16)
		i += 6
		character := rune(code)
		if utf16.IsSurrogate(character) {
			if character >= 0xDC00 || i+6 > len(body) || body[i:i+2] != `\u` {
				return "", false
			}
			low, _ := strconv.ParseUint(body[i+2:i+6], 16, 16)
			character = utf16.DecodeRune(character, rune(low))
			if character == utf8.RuneError {
				return "", false
			}
			i += 6
		}
		builder.WriteRune(character)
	}
	return builder.String(), true
}
