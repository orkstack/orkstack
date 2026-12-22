package main

import (
	"fmt"
	"sort"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

// protoImage is one buf-built descriptor set indexed by the elements the
// PROTO-BREAKING gate checks: services, rpcs, messages, enums, enum values
// and fields, with their full proto names, reserved names and ranges.
type protoImage struct {
	Files []*descriptorpb.FileDescriptorProto
	// Elements keyed by "kind fullName".
	Elements map[string]protoElement
	// Services, Methods, Messages, Enums by full name.
	Services map[string]*descriptorpb.ServiceDescriptorProto
	Methods  map[string]*protoMethod
	Messages map[string]*protoMessage
	Enums    map[string]*protoEnum
	// Usage maps a message full name to the full names of the methods that
	// use it as their request or response.
	Usage map[string]map[string]bool
	// MapValue maps a synthetic map-entry message full name to its value
	// field's type full name, for reachability through map fields.
	MapValue map[string]string
}

type protoElement struct {
	Kind     string
	FullName string
	BaseKind string
}

type protoMethod struct {
	FullName    string
	Service     string
	Input       string
	Output      string
	Procedure   string
	RequestType string
	Deprecated  bool
}

type protoMessage struct {
	FullName       string
	Parent         string // enclosing message full name, "" at top level
	File           string
	ReservedRanges []*descriptorpb.DescriptorProto_ReservedRange
	ReservedNames  map[string]bool
	Fields         map[string]protoFieldInfo
}

type protoFieldInfo struct {
	FullName   string
	Parent     string
	Name       string
	JSONName   string
	Number     int32
	TypeName   string
	Deprecated bool
}

type protoEnum struct {
	FullName       string
	Parent         string // enclosing message full name, "" at top level
	File           string
	ReservedRanges []*descriptorpb.EnumDescriptorProto_EnumReservedRange
	ReservedNames  map[string]bool
	Values         map[string]int32
	ValueFullName  map[string]string
	Deprecated     map[string]bool
}

func buildProtoImageFromFiles(files []*descriptorpb.FileDescriptorProto) (*protoImage, error) {
	return buildProtoImage(&descriptorpb.FileDescriptorSet{File: files})
}

func decodeProtoImage(b []byte) (*protoImage, error) {
	var fds descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(b, &fds); err != nil {
		return nil, fmt.Errorf("decode buf image: %w", err)
	}
	img, err := buildProtoImage(&fds)
	if err != nil {
		return nil, err
	}
	return img, nil
}

func buildProtoImage(fds *descriptorpb.FileDescriptorSet) (*protoImage, error) {
	img := &protoImage{
		Files:    fds.GetFile(),
		Elements: map[string]protoElement{},
		Services: map[string]*descriptorpb.ServiceDescriptorProto{},
		Methods:  map[string]*protoMethod{},
		Messages: map[string]*protoMessage{},
		Enums:    map[string]*protoEnum{},
		Usage:    map[string]map[string]bool{},
		MapValue: map[string]string{},
	}
	add := func(kind, full string) {
		key := kind + " " + full
		if _, dup := img.Elements[key]; dup {
			return
		}
		img.Elements[key] = protoElement{Kind: kind, FullName: full}
	}
	qual := func(pkg, name string) string {
		if pkg == "" {
			return name
		}
		return pkg + "." + name
	}
	var walkMessage func(file, pkg, parent string, m *descriptorpb.DescriptorProto) error
	walkEnum := func(file, pkg, parent string, e *descriptorpb.EnumDescriptorProto) error {
		full := qual(pkg, e.GetName())
		if parent != "" {
			full = parent + "." + e.GetName()
		}
		pe := &protoEnum{
			FullName:      full,
			Parent:        parent,
			File:          file,
			ReservedNames: map[string]bool{},
			Values:        map[string]int32{},
			ValueFullName: map[string]string{},
			Deprecated:    map[string]bool{},
		}
		for _, n := range e.GetReservedName() {
			pe.ReservedNames[n] = true
		}
		pe.ReservedRanges = append(pe.ReservedRanges, e.GetReservedRange()...)
		if _, dup := img.Enums[full]; dup {
			return fmt.Errorf("enum %s is declared twice", full)
		}
		img.Enums[full] = pe
		add("enum", full)
		for _, v := range e.GetValue() {
			vf := full + "." + v.GetName()
			pe.Values[v.GetName()] = v.GetNumber()
			pe.ValueFullName[v.GetName()] = vf
			pe.Deprecated[v.GetName()] = v.GetOptions().GetDeprecated()
			add("enum_value", vf)
		}
		return nil
	}
	walkMessage = func(file, pkg, parent string, m *descriptorpb.DescriptorProto) error {
		full := qual(pkg, m.GetName())
		if parent != "" {
			full = parent + "." + m.GetName()
		}
		if m.GetOptions().GetMapEntry() {
			// Synthetic map-entry nested messages are descriptor machinery,
			// not authored proto elements. Remember their value type for
			// reachability through map fields.
			for _, f := range m.GetField() {
				if f.GetNumber() == 2 {
					img.MapValue[full] = strings.TrimPrefix(f.GetTypeName(), ".")
				}
			}
			return nil
		}
		pm := &protoMessage{
			FullName:      full,
			Parent:        parent,
			File:          file,
			ReservedNames: map[string]bool{},
			Fields:        map[string]protoFieldInfo{},
		}
		for _, n := range m.GetReservedName() {
			pm.ReservedNames[n] = true
		}
		pm.ReservedRanges = append(pm.ReservedRanges, m.GetReservedRange()...)
		if _, dup := img.Messages[full]; dup {
			return fmt.Errorf("message %s is declared twice", full)
		}
		img.Messages[full] = pm
		add("message", full)
		for _, f := range m.GetField() {
			jsonName := f.GetJsonName()
			if jsonName == "" {
				jsonName = protoJSONName(f.GetName())
			}
			ff := full + "." + f.GetName()
			pm.Fields[f.GetName()] = protoFieldInfo{
				FullName:   ff,
				Parent:     full,
				Name:       f.GetName(),
				JSONName:   jsonName,
				Number:     f.GetNumber(),
				TypeName:   strings.TrimPrefix(f.GetTypeName(), "."),
				Deprecated: f.GetOptions().GetDeprecated(),
			}
			add("field", ff)
		}
		for _, nested := range m.GetNestedType() {
			if err := walkMessage(file, pkg, full, nested); err != nil {
				return err
			}
		}
		for _, en := range m.GetEnumType() {
			if err := walkEnum(file, pkg, full, en); err != nil {
				return err
			}
		}
		return nil
	}
	for _, file := range fds.GetFile() {
		pkg := file.GetPackage()
		for _, s := range file.GetService() {
			sf := qual(pkg, s.GetName())
			if _, dup := img.Services[sf]; dup {
				return nil, fmt.Errorf("service %s is declared twice", sf)
			}
			img.Services[sf] = s
			add("service", sf)
			for _, m := range s.GetMethod() {
				mf := sf + "." + m.GetName()
				pm := &protoMethod{
					FullName:    mf,
					Service:     sf,
					Input:       strings.TrimPrefix(m.GetInputType(), "."),
					Output:      strings.TrimPrefix(m.GetOutputType(), "."),
					Procedure:   "/" + sf + "/" + m.GetName(),
					Deprecated:  m.GetOptions().GetDeprecated(),
					RequestType: strings.TrimPrefix(m.GetInputType(), "."),
				}
				img.Methods[mf] = pm
				add("rpc", mf)
				for _, used := range []string{pm.Input, pm.Output} {
					if used == "" {
						continue
					}
					if img.Usage[used] == nil {
						img.Usage[used] = map[string]bool{}
					}
					img.Usage[used][mf] = true
				}
			}
		}
		for _, m := range file.GetMessageType() {
			if err := walkMessage(file.GetName(), pkg, "", m); err != nil {
				return nil, err
			}
		}
		for _, e := range file.GetEnumType() {
			if err := walkEnum(file.GetName(), pkg, "", e); err != nil {
				return nil, err
			}
		}
	}
	return img, nil
}

// protoJSONName is protobuf's default lowerCamelCase JSON name.
func protoJSONName(name string) string {
	var b strings.Builder
	upper := false
	for i, r := range name {
		if r == '_' {
			upper = true
			continue
		}
		if upper && i > 0 {
			if r >= 'a' && r <= 'z' {
				r = r - 'a' + 'A'
			}
			upper = false
		}
		b.WriteRune(r)
	}
	return b.String()
}

func inInt32Ranges(ranges []*descriptorpb.DescriptorProto_ReservedRange, n int32) bool {
	for _, r := range ranges {
		if n >= r.GetStart() && n < r.GetEnd() {
			return true
		}
	}
	return false
}

// inInt32RangesEnum reports whether n is in an enum's reserved ranges:
// EnumDescriptorProto.EnumReservedRange has inclusive start and end (the
// descriptor comments say so; field ReservedRange's end is exclusive).
func inInt32RangesEnum(ranges []*descriptorpb.EnumDescriptorProto_EnumReservedRange, n int32) bool {
	for _, r := range ranges {
		if n >= r.GetStart() && n <= r.GetEnd() {
			return true
		}
	}
	return false
}

// protoIndexHasReservedUnreserve compares a base image and the tree image for
// reserved names and numbers that vanished from a message or enum still in
// the tree. buf's RESERVED_*_NO_DELETE rules catch this; doing it here too
// keeps the check visible and unit-testable without a real buf build.
func reservedPreservationProblems(base, tree *protoImage) []string {
	var problems []string
	for full, bm := range base.Messages {
		tm, ok := tree.Messages[full]
		if !ok {
			continue
		}
		for n := range bm.ReservedNames {
			if !tm.ReservedNames[n] {
				problems = append(problems, fmt.Sprintf("message %s no longer reserves the name %q", full, n))
			}
		}
		for _, br := range bm.ReservedRanges {
			if !rangeCoveredBy(tm.ReservedRanges, br.GetStart(), br.GetEnd()) {
				problems = append(problems, fmt.Sprintf("message %s no longer reserves number range [%d, %d)", full, br.GetStart(), br.GetEnd()))
			}
		}
	}
	for full, be := range base.Enums {
		te, ok := tree.Enums[full]
		if !ok {
			continue
		}
		for n := range be.ReservedNames {
			if !te.ReservedNames[n] {
				problems = append(problems, fmt.Sprintf("enum %s no longer reserves the name %q", full, n))
			}
		}
		for _, br := range be.ReservedRanges {
			if !enumRangeCoveredBy(te.ReservedRanges, br.GetStart(), br.GetEnd()) {
				problems = append(problems, fmt.Sprintf("enum %s no longer reserves number range [%d, %d]", full, br.GetStart(), br.GetEnd()))
			}
		}
	}
	return problems
}

func rangeCoveredBy(ranges []*descriptorpb.DescriptorProto_ReservedRange, start, end int32) bool {
	for n := start; n < end; n++ {
		if !inInt32Ranges(ranges, n) {
			return false
		}
	}
	return true
}

// enumRangeCoveredBy reports whether every enum number in the inclusive
// range [start, end] is reserved by at least one of ranges. It merges the
// clipped intervals instead of iterating one number at a time, so a range
// reaching math.MaxInt32 stays bounded and cannot overflow.
func enumRangeCoveredBy(ranges []*descriptorpb.EnumDescriptorProto_EnumReservedRange, start, end int32) bool {
	if start > end {
		return false
	}
	type span struct{ start, end int64 }
	lo, hi := int64(start), int64(end)
	var spans []span
	for _, r := range ranges {
		rs, re := int64(r.GetStart()), int64(r.GetEnd())
		if re < lo || rs > hi {
			continue
		}
		if rs < lo {
			rs = lo
		}
		if re > hi {
			re = hi
		}
		if rs <= re {
			spans = append(spans, span{rs, re})
		}
	}
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].start != spans[j].start {
			return spans[i].start < spans[j].start
		}
		return spans[i].end < spans[j].end
	})
	cur := lo
	for _, sp := range spans {
		if sp.start > cur {
			return false
		}
		if sp.end >= cur {
			cur = sp.end + 1
		}
		if cur > hi {
			return true
		}
	}
	return cur > hi
}

// reservedRangeOverlap returns true when two reserved ranges share a number.
func reservedRangeOverlap(aStart, aEnd, bStart, bEnd int32) bool {
	return aStart < bEnd && bStart < aEnd
}

var _ = reservedRangeOverlap
