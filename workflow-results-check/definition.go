package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/big"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

// validateDefinition mirrors services.validate_definition, which loads the YAML with
// PyYAML's SafeLoader (YAML 1.1 implicit types) and accepts only the installer's
// common definition plus an optional string description.
func validateDefinition(data []byte) *Rejection {
	value, err := loadYAML(data)
	if err != nil {
		return reject("invalid workflow artifact definition", "%s", err)
	}
	if detail := matchDefinition(value); detail != "" {
		return reject("unsupported workflow artifact definition", "%s", detail)
	}
	return nil
}

type yamlKind int

const (
	yamlOther yamlKind = iota // null, bool, float, timestamp, binary, set, ...
	yamlString
	yamlInt
	yamlMap
	yamlSeq
)

type yamlValue struct {
	kind   yamlKind
	text   string
	number *big.Int
	keys   []string
	values map[string]yamlValue
	items  []yamlValue
}

// PyYAML reader: characters outside this set raise ReaderError.
var nonPrintable = regexp.MustCompile("[^\x09\x0A\x0D\x20-\x7E\u0085 -퟿-�\U00010000-\U0010FFFF]")

func loadYAML(data []byte) (yamlValue, error) {
	utf16 := bytes.HasPrefix(data, []byte{0xFF, 0xFE}) || bytes.HasPrefix(data, []byte{0xFE, 0xFF})
	if !utf16 {
		if !utf8.Valid(data) {
			return yamlValue{}, errors.New("not UTF-8")
		}
		if location := nonPrintable.FindIndex(data); location != nil {
			return yamlValue{}, fmt.Errorf("special character at byte %d", location[0])
		}
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var document yaml.Node
	if err := decoder.Decode(&document); errors.Is(err, io.EOF) {
		return yamlValue{kind: yamlOther}, nil // An empty stream loads as None.
	} else if err != nil {
		return yamlValue{}, err
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return yamlValue{}, errors.New("expected a single document in the stream")
	}
	return construct(&document)
}

const yamlTagPrefix = "tag:yaml.org,2002:"

func explicitTag(node *yaml.Node) string {
	if node.Style&yaml.TaggedStyle == 0 {
		return ""
	}
	return strings.Replace(node.Tag, "!!", yamlTagPrefix, 1)
}

func construct(node *yaml.Node) (yamlValue, error) {
	switch node.Kind {
	case yaml.DocumentNode:
		if len(node.Content) == 0 {
			return yamlValue{kind: yamlOther}, nil
		}
		return construct(node.Content[0])
	case yaml.AliasNode:
		return construct(node.Alias)
	case yaml.ScalarNode:
		return constructScalar(node)
	case yaml.SequenceNode:
		switch explicitTag(node) {
		case "", "!", yamlTagPrefix + "seq":
		case yamlTagPrefix + "omap", yamlTagPrefix + "pairs":
			return yamlValue{kind: yamlOther}, nil
		default:
			return yamlValue{}, fmt.Errorf("unsupported tag %s on a sequence", node.Tag)
		}
		value := yamlValue{kind: yamlSeq}
		for _, child := range node.Content {
			item, err := construct(child)
			if err != nil {
				return yamlValue{}, err
			}
			value.items = append(value.items, item)
		}
		return value, nil
	case yaml.MappingNode:
		return constructMapping(node)
	}
	return yamlValue{}, errors.New("unsupported YAML node")
}

func constructMapping(node *yaml.Node) (yamlValue, error) {
	kind := yamlMap
	switch explicitTag(node) {
	case "", "!", yamlTagPrefix + "map":
	case yamlTagPrefix + "set":
		kind = yamlOther
	default:
		return yamlValue{}, fmt.Errorf("unsupported tag %s on a mapping", node.Tag)
	}
	// _DefinitionLoader.construct_mapping: every key node must resolve to a string.
	for i := 0; i < len(node.Content); i += 2 {
		key := node.Content[i]
		for key.Kind == yaml.AliasNode {
			key = key.Alias
		}
		if key.Kind != yaml.ScalarNode || scalarTag(key) != yamlTagPrefix+"str" {
			return yamlValue{}, errors.New("definition keys must be strings")
		}
	}
	value := yamlValue{kind: kind, values: map[string]yamlValue{}}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := node.Content[i]
		for key.Kind == yaml.AliasNode {
			key = key.Alias
		}
		item, err := construct(node.Content[i+1])
		if err != nil {
			return yamlValue{}, err
		}
		if _, ok := value.values[key.Value]; ok {
			return yamlValue{}, errors.New("duplicate definition keys")
		}
		value.keys = append(value.keys, key.Value)
		value.values[key.Value] = item
	}
	return value, nil
}

// PyYAML's implicit resolvers (yaml/resolver.py), tried in registration order.
var implicitResolvers = []struct {
	tag     string
	pattern *regexp.Regexp
}{
	{"bool", regexp.MustCompile(`^(?:yes|Yes|YES|no|No|NO|true|True|TRUE|false|False|FALSE|on|On|ON|off|Off|OFF)$`)},
	{"float", regexp.MustCompile(`^(?:[-+]?(?:[0-9][0-9_]*)\.[0-9_]*(?:[eE][-+][0-9]+)?|\.[0-9][0-9_]*(?:[eE][-+][0-9]+)?|[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+\.[0-9_]*|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$`)},
	{"int", regexp.MustCompile(`^(?:[-+]?0b[0-1_]+|[-+]?0[0-7_]+|[-+]?(?:0|[1-9][0-9_]*)|[-+]?0x[0-9a-fA-F_]+|[-+]?[1-9][0-9_]*(?::[0-5]?[0-9])+)$`)},
	{"merge", regexp.MustCompile(`^(?:<<)$`)},
	{"null", regexp.MustCompile(`^(?:~|null|Null|NULL|)$`)},
	{"timestamp", regexp.MustCompile(`^(?:[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]|[0-9][0-9][0-9][0-9]-[0-9][0-9]?-[0-9][0-9]?(?:[Tt]|[ \t]+)[0-9][0-9]?:[0-9][0-9]:[0-9][0-9](?:\.[0-9]*)?(?:[ \t]*(?:Z|[-+][0-9][0-9]?(?::[0-9][0-9])?))?)$`)},
	{"value", regexp.MustCompile(`^(?:=)$`)},
}

func scalarTag(node *yaml.Node) string {
	if tag := explicitTag(node); tag != "" {
		if tag == "!" {
			return yamlTagPrefix + "str"
		}
		return tag
	}
	if node.Style&(yaml.DoubleQuotedStyle|yaml.SingleQuotedStyle|yaml.LiteralStyle|yaml.FoldedStyle) != 0 {
		return yamlTagPrefix + "str"
	}
	for _, resolver := range implicitResolvers {
		if resolver.pattern.MatchString(node.Value) {
			return yamlTagPrefix + resolver.tag
		}
	}
	return yamlTagPrefix + "str"
}

func constructScalar(node *yaml.Node) (yamlValue, error) {
	switch tag := scalarTag(node); tag {
	case yamlTagPrefix + "str":
		return yamlValue{kind: yamlString, text: node.Value}, nil
	case yamlTagPrefix + "int":
		number, ok := pyyamlInt(node.Value)
		if !ok {
			return yamlValue{}, fmt.Errorf("invalid int %q", node.Value)
		}
		return yamlValue{kind: yamlInt, number: number}, nil
	case yamlTagPrefix + "timestamp":
		if !validTimestamp(node.Value) {
			return yamlValue{}, fmt.Errorf("invalid timestamp %q", node.Value)
		}
		return yamlValue{kind: yamlOther}, nil
	case yamlTagPrefix + "bool", yamlTagPrefix + "float", yamlTagPrefix + "null", yamlTagPrefix + "binary":
		return yamlValue{kind: yamlOther}, nil
	default: // merge, value and unknown tags have no SafeLoader constructor.
		return yamlValue{}, fmt.Errorf("could not determine a constructor for %s", tag)
	}
}

// pyyamlInt mirrors SafeConstructor.construct_yaml_int.
func pyyamlInt(text string) (*big.Int, bool) {
	value := strings.ReplaceAll(text, "_", "")
	sign := big.NewInt(1)
	if value != "" && (value[0] == '-' || value[0] == '+') {
		if value[0] == '-' {
			sign = big.NewInt(-1)
		}
		value = value[1:]
	}
	parse := func(digits string, base int) (*big.Int, bool) {
		number, ok := new(big.Int).SetString(digits, base)
		if !ok {
			return nil, false
		}
		return number.Mul(number, sign), true
	}
	switch {
	case value == "0":
		return big.NewInt(0), true
	case strings.HasPrefix(value, "0b"):
		return parse(value[2:], 2)
	case strings.HasPrefix(value, "0x"):
		return parse(value[2:], 16)
	case strings.HasPrefix(value, "0"):
		return parse(value, 8)
	case strings.Contains(value, ":"):
		total, base := big.NewInt(0), big.NewInt(1)
		parts := strings.Split(value, ":")
		for i := len(parts) - 1; i >= 0; i-- {
			digit, ok := new(big.Int).SetString(parts[i], 10)
			if !ok {
				return nil, false
			}
			total.Add(total, digit.Mul(digit, base))
			base.Mul(base, big.NewInt(60))
		}
		return total.Mul(total, sign), true
	default:
		return parse(value, 10)
	}
}

var timestampParts = regexp.MustCompile(`^([0-9][0-9][0-9][0-9])-([0-9][0-9]?)-([0-9][0-9]?)(?:(?:[Tt]|[ \t]+)([0-9][0-9]?):([0-9][0-9]):([0-9][0-9])(?:\.[0-9]*)?(?:[ \t]*(Z|([-+])([0-9][0-9]?)(?::([0-9][0-9]))?))?)?$`)

// validTimestamp reports whether Python's datetime accepts the components.
func validTimestamp(text string) bool {
	match := timestampParts.FindStringSubmatch(text)
	if match == nil {
		return false
	}
	atoi := func(s string) int {
		n := 0
		for _, c := range s {
			n = n*10 + int(c-'0')
		}
		return n
	}
	year, month, day := atoi(match[1]), atoi(match[2]), atoi(match[3])
	if year < 1 || month < 1 || month > 12 || day < 1 ||
		time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC).Day() != day {
		return false
	}
	if match[4] == "" {
		return true
	}
	if atoi(match[4]) > 23 || atoi(match[5]) > 59 || atoi(match[6]) > 59 {
		return false
	}
	return match[9] == "" || atoi(match[9])*60+atoi(match[10]) < 24*60
}

// matchDefinition mirrors the equality and type checks in validate_definition.
func matchDefinition(definition yamlValue) string {
	if definition.kind != yamlMap {
		return "the definition is not a mapping"
	}
	values := map[string]yamlValue{}
	for key, value := range definition.values {
		values[key] = value
	}
	if description, ok := values["description"]; ok {
		if description.kind != yamlString {
			return "description must be a string"
		}
		delete(values, "description")
	}
	one := func(v yamlValue) bool { return v.kind == yamlInt && v.number.Cmp(big.NewInt(1)) == 0 }
	str := func(v yamlValue, s string) bool { return v.kind == yamlString && v.text == s }
	if len(values) != 3 || !one(values["version"]) || !str(values["name"], artifactKind) {
		return "expected only version: 1, name: " + artifactKind + ", artifacts and an optional description"
	}
	artifacts := values["artifacts"]
	if artifacts.kind != yamlMap || len(artifacts.values) != 1 {
		return "artifacts must declare only " + artifactKind
	}
	kind := artifacts.values[artifactKind]
	suffixes := kind.values["suffixes"]
	if kind.kind != yamlMap || len(kind.values) != 4 ||
		suffixes.kind != yamlSeq || len(suffixes.items) != 1 || !str(suffixes.items[0], resultsPath) ||
		!one(kind.values["min_count"]) || !one(kind.values["max_count"]) ||
		kind.values["schema"].kind != yamlMap || len(kind.values["schema"].values) != 0 {
		return artifactKind + " must be exactly suffixes: [" + resultsPath +
			"], min_count: 1, max_count: 1, schema: {} (custom constraints are not supported)"
	}
	return ""
}

const artifactKind = "workflow-results"
