package main

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
)

var procedureRE = regexp.MustCompile(`^/[A-Za-z0-9_.]+/[A-Za-z0-9_]+$`)

// parseProcedureList parses a scripts/*-rpcs.txt list: one Connect procedure
// per line. Blank lines and # comments are ignored. An empty list or a line
// that is not a procedure is an error (exit 3 in proto-check).
func parseProcedureList(data []byte, name string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for i, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(strings.TrimSuffix(raw, "\r"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !procedureRE.MatchString(line) {
			return nil, fmt.Errorf("%s:%d: %q is not a Connect procedure (/package.Service/Method)", name, i+1, line)
		}
		if seen[line] {
			continue
		}
		seen[line] = true
		out = append(out, line)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: the list is empty", name)
	}
	sort.Strings(out)
	return out, nil
}

func parseProcedureListFile(path, name string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	procs, err := parseProcedureList(b, name)
	if err != nil {
		return nil, err
	}
	return procs, nil
}

func procedureSet(procs []string) map[string]bool {
	m := make(map[string]bool, len(procs))
	for _, p := range procs {
		m[p] = true
	}
	return m
}

// orkerChecksForBase runs the per-base expand-then-use checks: procedures the
// tree's Orkers call are served by X; procedures X's Orkers call are not
// removed or unserved in the tree; a field or enum value removed from a
// message reachable from X's Orker-called procedures was deprecated in X.
func orkerChecksForBase(tag string, baseImg, treeImg *protoImage, treeOrker, baseOrker, baseServed, treeServed []string, baseOrkerPresent bool) []string {
	var out []string
	baseServedSet := procedureSet(baseServed)
	for _, p := range treeOrker {
		if !baseServedSet[p] {
			out = append(out, fmt.Sprintf("the Orker calls `%s`, which `%s` does not serve: land the engine half in a release first", p, tag))
		}
	}
	if !baseOrkerPresent {
		return out
	}
	treeServedSet := procedureSet(treeServed)
	treeDeclared := map[string]bool{}
	for _, m := range treeImg.Methods {
		treeDeclared[m.Procedure] = true
	}
	baseProcMethod := map[string]string{}
	for full, m := range baseImg.Methods {
		baseProcMethod[m.Procedure] = full
	}
	for _, p := range baseOrker {
		if !treeDeclared[p] || !treeServedSet[p] {
			out = append(out, fmt.Sprintf("Orkers of `%s` call `%s`: stop calling it for one release first", tag, p))
		}
	}
	// Reachability from procedures in X's orker-rpcs through field types.
	reachableMsgs := map[string]bool{}
	reachableEnums := map[string]bool{}
	var queue []string
	addType := func(t string) {
		if t == "" {
			return
		}
		if mv, ok := baseImg.MapValue[t]; ok {
			t = mv
		}
		if _, ok := baseImg.Messages[t]; ok {
			if !reachableMsgs[t] {
				reachableMsgs[t] = true
				queue = append(queue, t)
			}
			return
		}
		if _, ok := baseImg.Enums[t]; ok {
			reachableEnums[t] = true
		}
	}
	for _, p := range baseOrker {
		m := baseImg.Methods[baseProcMethod[p]]
		if m == nil {
			continue
		}
		addType(m.Input)
		addType(m.Output)
	}
	for len(queue) > 0 {
		full := queue[0]
		queue = queue[1:]
		msg := baseImg.Messages[full]
		if msg == nil {
			continue
		}
		for _, f := range msg.Fields {
			addType(f.TypeName)
		}
	}
	var msgNames []string
	for m := range reachableMsgs {
		msgNames = append(msgNames, m)
	}
	sort.Strings(msgNames)
	for _, msgFull := range msgNames {
		msg := baseImg.Messages[msgFull]
		var fnames []string
		for n := range msg.Fields {
			fnames = append(fnames, n)
		}
		sort.Strings(fnames)
		for _, name := range fnames {
			f := msg.Fields[name]
			if _, present := treeImg.Elements[removalKey("field", f.FullName)]; present {
				continue
			}
			if !f.Deprecated {
				out = append(out, fmt.Sprintf("`%s` is used by Orkers of `%s`: deprecate it for one release first", f.FullName, tag))
			}
		}
	}
	var enumNames []string
	for e := range reachableEnums {
		enumNames = append(enumNames, e)
	}
	sort.Strings(enumNames)
	for _, enumFull := range enumNames {
		en := baseImg.Enums[enumFull]
		var vnames []string
		for n := range en.ValueFullName {
			vnames = append(vnames, n)
		}
		sort.Strings(vnames)
		for _, name := range vnames {
			vf := en.ValueFullName[name]
			if _, present := treeImg.Elements[removalKey("enum_value", vf)]; present {
				continue
			}
			if !en.Deprecated[name] {
				out = append(out, fmt.Sprintf("`%s` is used by Orkers of `%s`: deprecate it for one release first", vf, tag))
			}
		}
	}
	return out
}
