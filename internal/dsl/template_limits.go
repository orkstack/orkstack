package dsl

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"text/template"
	"text/template/parse"

	"google.golang.org/protobuf/reflect/protoreflect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// MaxTemplateBytes is the longest template text OrkStack parses: 64 KiB, in
// every field that takes a template. Go's template parser recurses once per
// open {{if}}, {{with}} or {{range}} block with no depth limit, and an opener
// is at least 7 bytes, so the limit keeps nesting under about 10,000 levels
// and the parse's time and memory bounded. It is checked before the text is parsed, never after.
const MaxTemplateBytes = 64 << 10

// MaxRenderedBytes is the most a template may print: 8 MiB. text/template
// holds what it prints in memory, and a single printed value is built in
// full before the cap sees it, and OrkStack's own copy and the guard's
// make the peak about three times it. The text builtins draw from
// MaxRenderWorkBytes, so no one value is built past that.
const MaxRenderedBytes = 8 << 20

// MaxConditionOutputBytes is the most a condition may print. Its output is
// only compared with a few short spellings of false, so it never needs more.
const MaxConditionOutputBytes = 64 << 10

// ErrTemplateTooLong is a template longer than MaxTemplateBytes.
var ErrTemplateTooLong = errors.New("template too long")

// ErrConditionRefused is a condition that uses something a condition may not:
// a function outside conditionFuncs, or range, define, template or block.
var ErrConditionRefused = errors.New("condition not allowed")

// ErrRenderTooLarge is a template that printed more than its cap.
var ErrRenderTooLarge = errors.New("template output too large")

// MaxRenderSteps bounds the work of one rendered document: every block that
// runs and every pipeline that is evaluated is a step, so a template that
// loops without printing ends with ErrRenderBudget instead of holding its
// process.
const MaxRenderSteps = 1 << 20

// TemplateCallSteps and TemplateCallDepthSteps are what a {{template}} or
// {{block}} call costs in steps, besides its pipeline: the first for every
// call, the second for each block the call sits in. A body that calls itself
// nests as deep as the budget lets it, and each level holds the stack of the
// blocks around the call; these keep the deepest nest, measured, to 128 MiB of
// allocated stack (about 50 MiB in use), far from the 512 MiB at which the
// process would be lost.
const (
	TemplateCallSteps      = 64
	TemplateCallDepthSteps = 16
)

// MaxBuiltStringBytes is the longest string a text builtin (print, printf,
// println, html, js, urlquery, sh) may return: 1 MiB, four copies of the 256 KiB
// payload limit, which is as much as a run's own values can need to join. It
// keeps one comparison or copy of a string a template holds, which
// text/template cannot be interrupted in, to a bounded amount of work.
const MaxBuiltStringBytes = 1 << 20

// MaxRenderWorkBytes bounds the work one rendered document may do on text: in
// print, printf, println, html, js and urlquery, an upper bound of what they
// build, and in a range, sixteen for each element it ranges over. It ends a template that grows a
// string by doubling it, or builds gigabytes in one printf width, with
// ErrRenderBudget, however little of it is printed.
const MaxRenderWorkBytes = 32 << 20

// TemplateBudgetExceededCode is the machine-readable reason of a template that
// did more work or printed more than its limits: it is not a template error of
// the author's text, and no retry or other input of the same size changes it.
const TemplateBudgetExceededCode = "TEMPLATE_BUDGET_EXCEEDED"

// IsBudgetError reports whether err is a template that went past its limits:
// its work budget, or the text it may print.
func IsBudgetError(err error) bool {
	return errors.Is(err, ErrRenderBudget) || errors.Is(err, ErrRenderTooLarge)
}

// ErrRenderBudget is a template that did more work than its budget: steps or bytes of text.
var ErrRenderBudget = errors.New("template exceeded its work budget")

// CheckTemplateLength refuses text longer than MaxTemplateBytes. Call it
// before parsing anything an author or a stored document supplied.
func CheckTemplateLength(text string) error {
	if len(text) > MaxTemplateBytes {
		return fmt.Errorf("%w: %d bytes, the limit is %d", ErrTemplateTooLong, len(text), MaxTemplateBytes)
	}
	return nil
}

// conditionFuncs are the only functions a condition may call. None of them
// builds a longer string than its arguments, so a condition's cost stays in
// proportion to the values it reads. It decides whether a condition fails
// inside workflow code. A change to it that fails a condition that succeeded
// is not gated by workflow.GetVersion: a stored condition that the rules now
// refuse fails its task, as `docs/DSL.md` says.
var conditionFuncs = map[string]struct{}{
	"eq": {}, "ne": {}, "lt": {}, "le": {}, "gt": {}, "ge": {},
	"and": {}, "or": {}, "not": {}, "index": {}, "len": {}, "slice": {},
}

// MaxConditionSteps and MaxConditionWorkBytes are the work one condition may
// do: pipeline nodes and bytes of text its comparisons read. A condition runs
// inside workflow code, which cannot be cancelled, and is run again on every
// replay, so its cost is bounded by work, never by the clock. They are far past
// what a boolean expression needs and far below a document's template budget.
const (
	// DocumentComparisonWeight is the steps each operand of a comparison or of
	// index costs in a document: each pair runs a helper template, which takes
	// longer than a step of ordinary work.
	DocumentComparisonWeight = 2
	// ConditionComparisonWeight is the steps each operand of a comparison or
	// of index costs in a condition.
	ConditionComparisonWeight = 16
	MaxConditionSteps         = 1 << 14
	MaxConditionWorkBytes     = 4 << 20
)

// MaxConditionOperands is the most operands one call in a condition may take,
// a piped value included. eq compares its first operand with each of the
// others, so a call's cost grows with their number times their length. The
// condition's work budget bounds the whole condition; this bounds a call.
const MaxConditionOperands = 64

// CheckConditionText is the rule for a condition's text: within the length
// limit, and, once parsed, calling only conditionFuncs and using no range,
// define, template or block. text/template cannot be cancelled and has no
// step budget of its own: refusing the constructs that loop or call themselves
// leaves a condition that runs each node once, and NewConditionBudget bounds
// the work of those nodes. The validator and the engine both call it.
func CheckConditionText(text string) error {
	if err := CheckTemplateLength(text); err != nil {
		return err
	}
	if !strings.Contains(text, "{{") {
		return nil
	}
	tmpl, err := Parse("condition", text)
	if err != nil {
		return fmt.Errorf("template parse error: %w", err)
	}
	return checkConditionTemplate(tmpl)
}

func checkConditionTemplate(tmpl *template.Template) error {
	trees := tmpl.Templates()
	sort.Slice(trees, func(i, j int) bool { return trees[i].Name() < trees[j].Name() })
	for _, t := range trees {
		if t.Name() != tmpl.Name() {
			return fmt.Errorf("%w: a condition may not define a template (%q)", ErrConditionRefused, t.Name())
		}
		if t.Tree == nil {
			continue
		}
		if err := checkConditionNode(t.Tree.Root); err != nil {
			return err
		}
	}
	return nil
}

func checkConditionNode(node parse.Node) error {
	switch typed := node.(type) {
	case nil:
		return nil
	case *parse.ListNode:
		if typed == nil {
			return nil
		}
		for _, child := range typed.Nodes {
			if err := checkConditionNode(child); err != nil {
				return err
			}
		}
	case *parse.ActionNode:
		return checkConditionNode(typed.Pipe)
	case *parse.PipeNode:
		if typed == nil {
			return nil
		}
		for i, cmd := range typed.Cmds {
			operands := len(cmd.Args) - 1
			if i > 0 {
				operands++ // the value piped in
			}
			if operands > MaxConditionOperands {
				return fmt.Errorf("%w: a call may take at most %d operands, this one takes %d", ErrConditionRefused, MaxConditionOperands, operands)
			}
			if err := checkConditionNode(cmd); err != nil {
				return err
			}
		}
	case *parse.CommandNode:
		for _, arg := range typed.Args {
			if err := checkConditionNode(arg); err != nil {
				return err
			}
		}
	case *parse.ChainNode:
		return checkConditionNode(typed.Node)
	case *parse.IdentifierNode:
		if _, ok := conditionFuncs[typed.Ident]; !ok {
			return fmt.Errorf("%w: a condition may call only eq, ne, lt, le, gt, ge, and, or, not, index, len and slice, not %q", ErrConditionRefused, typed.Ident)
		}
	case *parse.IfNode:
		return checkConditionBranch(&typed.BranchNode)
	case *parse.WithNode:
		return checkConditionBranch(&typed.BranchNode)
	case *parse.RangeNode:
		return fmt.Errorf("%w: a condition may not use range", ErrConditionRefused)
	case *parse.TemplateNode:
		return fmt.Errorf("%w: a condition may not use template or block", ErrConditionRefused)
	}
	return nil
}

func checkConditionBranch(branch *parse.BranchNode) error {
	if err := checkConditionNode(branch.Pipe); err != nil {
		return err
	}
	if err := checkConditionNode(branch.List); err != nil {
		return err
	}
	return checkConditionNode(branch.ElseList)
}

// CappedBuffer collects what a template prints and fails the write that would
// take it past Max, with ErrRenderTooLarge, so a template stops as soon as it
// has printed too much and the process never holds more than Max of it.
//
// With a Budget, every byte also comes out of the document's printed
// allowance, so many strings of one document cannot each print the most.
type CappedBuffer struct {
	Max    int
	Budget *RenderBudget
	buf    []byte
}

// Write appends p, or fails once the total would exceed Max.
func (b *CappedBuffer) Write(p []byte) (int, error) {
	if len(b.buf)+len(p) > b.Max {
		return 0, fmt.Errorf("%w: more than %d bytes", ErrRenderTooLarge, b.Max)
	}
	if b.Budget != nil {
		if int64(len(p)) > b.Budget.printed {
			return 0, fmt.Errorf("%w: more than %d bytes in all the templates of one document", ErrRenderTooLarge, MaxRenderedBytes)
		}
		b.Budget.printed -= int64(len(p))
	}
	b.buf = append(b.buf, p...)
	return len(p), nil
}

// String is what was written.
func (b *CappedBuffer) String() string { return string(b.buf) }

// checkTemplateLengths refuses any string of wf longer than MaxTemplateBytes
// that holds a template action, in whatever field it sits (a condition, a
// with: value at any depth, an output, each.over). Validation calls it before
// anything parses: several parse sites (the joins rule, each.over, the output
// collectors) run ahead of the per-field check and would otherwise meet an
// unbounded document. It walks the message by reflection, so a field added
// later is covered without a change here.
func checkTemplateLengths(wf *orkstackv1.Orkflow) error {
	// Each text first, so one that is itself too long is named as that, then
	// the conditions' total.
	if err := checkMessageLengths(wf.ProtoReflect(), ""); err != nil {
		return err
	}
	return CheckConditionTotal(wf)
}

// MaxOrkflowConditionBytes is the most text the conditions of one Orkflow may
// hold in all, counted for each task that declares one (a YAML alias counts
// each time it is used). Every run parses each condition it classifies, in
// workflow code that cannot be cancelled, so the total bounds that work as
// MaxTemplateBytes bounds one condition's.
const MaxOrkflowConditionBytes = 256 << 10

// CheckConditionTotal refuses an Orkflow whose conditions hold more than
// MaxOrkflowConditionBytes in all. It reads only lengths, so it runs before
// anything parses.
func CheckConditionTotal(wf *orkstackv1.Orkflow) error {
	var total int
	for _, task := range wf.GetTasks() {
		total += len(task.GetCondition())
		if total > MaxOrkflowConditionBytes {
			return validationError("tasks", fmt.Errorf("the conditions of this orkflow hold more than %d KiB in all: a condition is parsed every time a run reaches its task, so shorten them or move the logic into a task",
				MaxOrkflowConditionBytes>>10))
		}
	}
	return nil
}

func checkMessageLengths(msg protoreflect.Message, path string) error {
	var failure error
	msg.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Name() == "source_yaml" {
			// The authored document itself, not a template: it holds every
			// template of the Orkflow, which are checked one by one.
			return true
		}
		at := path + "." + string(fd.Name())
		switch {
		case fd.IsList():
			list := v.List()
			for i := 0; i < list.Len() && failure == nil; i++ {
				failure = checkValueLengths(fd, list.Get(i), fmt.Sprintf("%s[%d]", at, i))
			}
		case fd.IsMap():
			v.Map().Range(func(k protoreflect.MapKey, mv protoreflect.Value) bool {
				failure = checkValueLengths(fd.MapValue(), mv, at+"."+k.String())
				return failure == nil
			})
		default:
			failure = checkValueLengths(fd, v, at)
		}
		return failure == nil
	})
	return failure
}

func checkValueLengths(fd protoreflect.FieldDescriptor, v protoreflect.Value, at string) error {
	switch fd.Kind() {
	case protoreflect.StringKind:
		if text := v.String(); len(text) > MaxTemplateBytes && strings.Contains(text, "{{") {
			return fmt.Errorf("%s: %w: %d bytes, the limit is %d", strings.TrimPrefix(at, "."), ErrTemplateTooLong, len(text), MaxTemplateBytes)
		}
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return checkMessageLengths(v.Message(), at)
	}
	return nil
}
