package main

import (
	"fmt"
	"os"
	"strings"
)

// protoRemoval is one line of scripts/proto-removals.txt (design
// PROTO-BREAKING point 1): a removed proto element, the name API users see and
// the reason the removal is safe for histories and stored objects.
type protoRemoval struct {
	Kind       string `json:"kind"`
	FullName   string `json:"full_name"`
	UserFacing string `json:"user_facing"`
	Reason     string `json:"reason"`
	Line       int    `json:"-"`
}

// protoRemovalKinds is the closed set of element kinds a removal line may
// name.
var protoRemovalKinds = map[string]bool{
	"service":    true,
	"rpc":        true,
	"message":    true,
	"enum":       true,
	"enum_value": true,
	"field":      true,
}

// parseProtoRemovals parses the whole file. It refuses an unknown kind, a
// duplicate element, a missing column and an empty reason; every refusal names
// the line number within the input. Blank lines are ignored. The file has no
// header.
func parseProtoRemovals(data []byte) ([]protoRemoval, error) {
	text := string(data)
	lines := strings.Split(text, "\n")
	// A trailing newline yields one empty final element, not a line.
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	var out []protoRemoval
	seen := map[string]int{}
	for i, raw := range lines {
		n := i + 1
		line := strings.TrimSuffix(raw, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		cols := strings.Split(line, "|")
		if len(cols) != 3 {
			return nil, fmt.Errorf("line %d: want 3 columns separated by \" | \", got %d", n, len(cols))
		}
		first := strings.TrimSpace(cols[0])
		user := strings.TrimSpace(cols[1])
		reason := strings.TrimSpace(cols[2])
		if reason == "" {
			return nil, fmt.Errorf("line %d: the reason is empty", n)
		}
		if user == "" {
			return nil, fmt.Errorf("line %d: the user-facing name is empty", n)
		}
		fields := strings.Fields(first)
		if len(fields) != 3 || fields[0] != "remove" {
			return nil, fmt.Errorf("line %d: want \"remove <kind> <full name> | <user-facing name> | <reason>\"", n)
		}
		kind, full := fields[1], fields[2]
		if !protoRemovalKinds[kind] {
			return nil, fmt.Errorf("line %d: unknown kind %q (one of service, rpc, message, enum, enum_value, field)", n, kind)
		}
		if strings.ContainsAny(full, " \t\r\n") {
			return nil, fmt.Errorf("line %d: the full name %q holds whitespace", n, full)
		}
		if prev, dup := seen[full]; dup {
			return nil, fmt.Errorf("line %d: %s %s is already listed on line %d", n, kind, full, prev)
		}
		seen[full] = n
		out = append(out, protoRemoval{Kind: kind, FullName: full, UserFacing: user, Reason: reason, Line: n})
	}
	return out, nil
}

// formatProtoRemovals serialises removals in the parser's own line format,
// one line per removal with a trailing newline. An empty list formats to no
// bytes (the file has no header).
func formatProtoRemovals(removals []protoRemoval) []byte {
	var b strings.Builder
	for _, r := range removals {
		fmt.Fprintf(&b, "remove %s %s | %s | %s\n", r.Kind, r.FullName, r.UserFacing, r.Reason)
	}
	return []byte(b.String())
}

// readProtoRemovalsFile reads and parses a removals list.
func readProtoRemovalsFile(path string) ([]protoRemoval, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	rs, err := parseProtoRemovals(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return rs, nil
}
