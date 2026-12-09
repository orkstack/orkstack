package dsl

import (
	"fmt"
	"reflect"
	"strings"

	"go.yaml.in/yaml/v4"
)

// MergeTagError is a merge the YAML decoder would read where none can stand:
// an explicit !!merge tag, on a key or a value, or a << written as a value
// that is not a string. go-yaml reads either as a merge directive, and a
// merge directive that is not a mapping key means nothing, so the decoder
// would drop the value without a word.
type MergeTagError struct {
	Path   string
	Line   int
	Reason string
}

func (e *MergeTagError) Error() string {
	return fmt.Sprintf("line %d: %s: %s", e.Line, e.Path, e.Reason)
}

const (
	mergeTagReason   = "the tag !!merge is not allowed; write the key or value without it, and a merge as <<: *anchor"
	mergeValueReason = "<< is a merge key, not a value; write the value here"
)

// RefuseMergeTags reads source against the type it decodes into, doc, and
// returns the first merge it holds where none can stand (MergeTagError), or
// nil. A data position (a yaml.Node field) is left to the strict mapping,
// which refuses every merge in its own words; a plain <<: key merges as it
// always did; a << for a string is the text <<. A source that does not parse
// is the decoder's to refuse.
func RefuseMergeTags(source []byte, doc any) error {
	return refuseMergeTags(source, doc)
}

// mergeTagRefusal is RefuseMergeTags as a document's ValidationError, at the
// merge's path.
func mergeTagRefusal(source []byte, doc any) error {
	err := refuseMergeTags(source, doc)
	if refused, ok := err.(*MergeTagError); ok {
		return validationError(refused.Path, refused)
	}
	return err
}

func refuseMergeTags(source []byte, doc any) error {
	var root yaml.Node
	if yaml.Unmarshal(source, &root) != nil {
		return nil
	}
	w := mergeTagWalk{walked: map[walkedNode]bool{}, fields: map[reflect.Type]map[string]reflect.Type{},
		lines: yamlLines(source)}
	return w.walk(&root, reflect.TypeOf(doc), "")
}

// mergeTagWalk walks a node tree against the Go type it decodes into, each
// node once per type, as unknownKeyWalk does.
type mergeTagWalk struct {
	walked map[walkedNode]bool
	fields map[reflect.Type]map[string]reflect.Type
	// lines are the source's lines, which mergeLine reads.
	lines []string
}

// yamlBreaks are the line breaks go-yaml counts a node's line by: CRLF, CR,
// LF, NEL and the Unicode line and paragraph separators.
var yamlBreaks = strings.NewReplacer("\r\n", "\n", "\r", "\n", "\u0085", "\n", "\u2028", "\n", "\u2029", "\n")

// yamlLines splits source into lines as go-yaml numbers them, with a leading
// byte-order mark removed, since go-yaml does not count it in a column.
func yamlLines(source []byte) []string {
	return strings.Split(strings.TrimPrefix(yamlBreaks.Replace(string(source)), "\ufeff"), "\n")
}

// mergeLine is the line of a node's merge itself: its tag, or its << text.
// go-yaml dates a node from its first property, so a node whose anchor and
// tag (or anchor and <<) are on two lines starts on the anchor's, a line that
// shows the author no merge. Reading from the node's start past its anchor,
// white space, line breaks and comments reaches the tag or the text; a
// position that does not fit the source keeps go-yaml's line.
func (w *mergeTagWalk) mergeLine(node *yaml.Node) int {
	line, col := node.Line, node.Column-1
	for line >= 1 && line <= len(w.lines) {
		text := []rune(w.lines[line-1])
		if col < 0 || col > len(text) {
			return node.Line
		}
		for col < len(text) && (text[col] == ' ' || text[col] == '\t') {
			col++
		}
		switch {
		case col == len(text):
			line, col = line+1, 0 // the properties go on on the next line
		case text[col] == '#' && (col == 0 || text[col-1] == ' ' || text[col-1] == '\t'):
			line, col = line+1, 0 // a comment runs to the end of its line
		case text[col] == '&':
			for col < len(text) && text[col] != ' ' && text[col] != '\t' {
				col++ // the anchor's name
			}
		default:
			return line // the tag, or the << itself
		}
	}
	return node.Line
}

// explicitMerge reports a node written with the !!merge tag.
func explicitMerge(node *yaml.Node) bool {
	return node.Tag == "!!merge" && node.Style&yaml.TaggedStyle != 0
}

// plainMerge reports a plain << scalar, which go-yaml reads as a merge.
func plainMerge(node *yaml.Node) bool {
	return node.Kind == yaml.ScalarNode && node.Tag == "!!merge" && node.Style&yaml.TaggedStyle == 0
}

func (w *mergeTagWalk) walk(node *yaml.Node, t reflect.Type, path string) error {
	for node != nil && (node.Kind == yaml.DocumentNode || node.Kind == yaml.AliasNode) {
		if node.Kind == yaml.AliasNode {
			node = node.Alias
			continue
		}
		if len(node.Content) == 0 {
			return nil
		}
		node = node.Content[0]
	}
	if node == nil || t == nil || t == yamlNodeType {
		return nil
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
		if t == yamlNodeType {
			return nil
		}
	}
	if explicitMerge(node) {
		return &MergeTagError{Path: path, Line: w.mergeLine(node), Reason: mergeTagReason}
	}
	at := walkedNode{node: node, t: t}
	if w.walked[at] {
		return nil
	}
	w.walked[at] = true
	switch node.Kind {
	case yaml.ScalarNode:
		if plainMerge(node) && t.Kind() != reflect.String {
			return &MergeTagError{Path: path, Line: w.mergeLine(node), Reason: mergeValueReason}
		}
	case yaml.MappingNode:
		if t.Kind() != reflect.Struct && t.Kind() != reflect.Map {
			return nil
		}
		for i := 0; i+1 < len(node.Content); i += 2 {
			key, value := node.Content[i], node.Content[i+1]
			if key.Kind == yaml.AliasNode && key.Alias != nil {
				key = key.Alias
			}
			if explicitMerge(key) {
				return &MergeTagError{Path: joinPath(path, key.Value), Line: w.mergeLine(key), Reason: mergeTagReason}
			}
			if plainMerge(key) {
				// The merged mappings deliver their keys here.
				if err := w.mergeSources(value, t, path); err != nil {
					return err
				}
				continue
			}
			var child reflect.Type
			if t.Kind() == reflect.Map {
				child = t.Elem()
			} else if field, declared := w.structFields(t)[key.Value]; declared {
				child = field
			} else {
				continue // the strict decode refuses it by name
			}
			if err := w.walk(value, child, joinPath(path, key.Value)); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		if t.Kind() != reflect.Slice && t.Kind() != reflect.Array {
			return nil
		}
		for i, item := range node.Content {
			if err := w.walk(item, t.Elem(), fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	}
	return nil
}

// mergeSources walks what a <<: key merges, a mapping or a list of them,
// against the type the keys land in.
func (w *mergeTagWalk) mergeSources(value *yaml.Node, t reflect.Type, path string) error {
	if value.Kind == yaml.AliasNode && value.Alias != nil {
		value = value.Alias
	}
	if value.Kind != yaml.SequenceNode {
		return w.walk(value, t, path)
	}
	for _, item := range value.Content {
		if err := w.walk(item, t, path); err != nil {
			return err
		}
	}
	return nil
}

func (w *mergeTagWalk) structFields(t reflect.Type) map[string]reflect.Type {
	if fields, ok := w.fields[t]; ok {
		return fields
	}
	fields := yamlFields(t)
	w.fields[t] = fields
	return fields
}
