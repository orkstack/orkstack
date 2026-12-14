package dsl

import (
	"errors"
	"fmt"
	"text/template"
	"text/template/parse"
)

// NoValueMarker is what text/template prints for a value that is present and
// nil. Rendering it would silently corrupt a command or a URL, so a nil value
// that reaches the output is an error. The same ten characters are also what a
// user's data, or an author's literal text, may legitimately spell, however
// they came together, and those render as themselves.
const NoValueMarker = "<no value>"

// nilCheck is the name the guard gives the function it appends to every
// action that prints. An author cannot write it: the template is parsed
// before the function exists.
const nilCheck = "ork_print_nil_check"

// printCharge is the name of the stage ExecuteBudgeted appends to every
// printing pipeline: it charges the budget for formatting the value.
const printCharge = "ork_print_charge"

// stepCheck is the function the guard puts at the start of every block of a
// template, so each pass of a loop and each call of a defined template counts
// one step. text/template cannot be cancelled and a loop that prints nothing
// never meets the output cap; the step budget is what ends it.
const stepCheck = "ork_step_check"

// callCharge is the function the guard puts before every {{template}} and
// {{block}} call: it charges the call's weight, TemplateCallSteps plus TemplateCallDepthSteps for each block it sits in.
const callCharge = "ork_call_charge"

// tickCheck is the function the guard appends to every pipeline that is
// evaluated: it counts one step.
const tickCheck = "ork_tick"

// rangeCheck is the function the guard appends to the pipeline of every range.
const rangeCheck = "ork_range_check"

// Stage names where a TemplateError arose.
const (
	StageParse  = "parse"
	StageRender = "render"
)

// ErrNoValue is the render-stage error for a template that printed a nil
// value.
var ErrNoValue = errors.New("template resolved to " + NoValueMarker)

// TemplateError is a template that did not render. Stage says whether it did
// not parse or did not execute; Err is the cause, ErrNoValue for a nil value.
type TemplateError struct {
	Stage string
	Err   error
}

func (e *TemplateError) Error() string { return e.Stage + ": " + e.Err.Error() }
func (e *TemplateError) Unwrap() error { return e.Err }

// ExecuteChecked parses text with the caller's options and functions, runs it
// against data and returns what it printed, refusing a nil value that would
// print as NoValueMarker.
//
// A nil value is found where it is printed, not in the text it printed. The
// marker in the output can come from a nil value, from a string in data or in
// the template that spells it, or from pieces that only spell it side by side,
// and the output cannot say which. So every action that prints gets one more
// stage on its pipeline, the way html/template adds its escapers, that sees
// the value about to be printed and notes whether it is nil. The template
// then runs once, on the real data, and its output is returned exactly as
// text/template wrote it.
func ExecuteChecked(text string, data map[string]any, parse func(text string) (*template.Template, error)) (string, error) {
	return ExecuteCheckedWithin(NewRenderBudget(), text, data, parse)
}

// ExecuteCheckedWithin is ExecuteChecked drawing on a budget the caller shares
// across every template of one document, so a document of many templates
// cannot do many times the work of one.
func ExecuteCheckedWithin(budget *RenderBudget, text string, data map[string]any, parse func(text string) (*template.Template, error)) (string, error) {
	if err := CheckTemplateLength(text); err != nil {
		return "", &TemplateError{Stage: StageParse, Err: err}
	}
	tmpl, err := parse(text)
	if err != nil {
		return "", &TemplateError{Stage: StageParse, Err: err}
	}
	printedNil := false
	funcs := budget.funcs()
	funcs[nilCheck] = func(value any) any {
		if value == nil {
			printedNil = true
		}
		return value
	}
	// fmt formats and sorts a whole map before the output cap sees a byte of it.
	checkNil := funcs[nilCheck].(func(any) any)
	funcs[nilCheck] = func(value any) (any, error) {
		if _, err := budget.chargePrint(value); err != nil {
			return nil, err
		}
		return checkNil(value), nil
	}
	tmpl.Funcs(funcs)
	guardPrints(tmpl, true)
	buf := CappedBuffer{Max: MaxRenderedBytes, Budget: budget}
	if err := tmpl.Execute(&buf, data); err != nil {
		if errors.Is(err, ErrRenderBudget) {
			err = fmt.Errorf("%w (at most %d steps and %d MiB of text work for the whole document, and no string it builds over %d KiB)", ErrRenderBudget, MaxRenderSteps, MaxRenderWorkBytes>>20, MaxBuiltStringBytes>>10)
		}
		return "", &TemplateError{Stage: StageRender, Err: err}
	}
	if printedNil {
		return "", &TemplateError{Stage: StageRender, Err: ErrNoValue}
	}
	return buf.String(), nil
}

// guardPrints appends the nil check (or, with nilGuard false, the print charge)
// to every pipeline of tmpl, and of the templates defined beside it, that is
// printed. A pipeline that declares a
// variable, or tests a branch, or is handed to a template, prints nothing.
func guardPrints(tmpl *template.Template, nilGuard bool) {
	seen := map[*parse.Tree]bool{}
	for _, t := range tmpl.Templates() {
		if t.Tree != nil && !seen[t.Tree] {
			seen[t.Tree] = true
			guardList(t.Tree.Root, nilGuard, 0)
		}
	}
}

// guardList guards the nodes of list, which sits depth blocks deep in its
// template. A template that calls itself nests: each call holds the stack of
// the blocks around it, which nothing but the step budget bounds, so a call is
// charged a fixed weight and more for each block it sits in, as deep a nest
// holds more stack for each step it costs.
func guardList(list *parse.ListNode, nilGuard bool, depth int) {
	if list == nil {
		return
	}
	nodes := make([]parse.Node, 0, len(list.Nodes)+2)
	for _, node := range list.Nodes {
		switch typed := node.(type) {
		case *parse.ActionNode:
			tickPipe(typed.Pipe, tickCheck)
			if pipe := typed.Pipe; len(pipe.Decl) == 0 {
				name := nilCheck
				if !nilGuard {
					// A condition's values come from JSON, so passing one through
					// the stage as any loses nothing a String method would add.
					name = printCharge
				}
				pipe.Cmds = append(pipe.Cmds, &parse.CommandNode{
					NodeType: parse.NodeCommand, Pos: pipe.Pos, Args: []parse.Node{parse.NewIdentifier(name).SetPos(pipe.Pos)},
				})
			}
		case *parse.IfNode:
			tickPipe(typed.Pipe, tickCheck)
			guardList(typed.List, nilGuard, depth+1)
			guardList(typed.ElseList, nilGuard, depth+1)
		case *parse.RangeNode:
			tickPipe(typed.Pipe, rangeCheck)
			guardList(typed.List, nilGuard, depth+1)
			guardList(typed.ElseList, nilGuard, depth+1)
		case *parse.WithNode:
			tickPipe(typed.Pipe, tickCheck)
			guardList(typed.List, nilGuard, depth+1)
			guardList(typed.ElseList, nilGuard, depth+1)
		case *parse.TemplateNode:
			tickPipe(typed.Pipe, tickCheck)
			weight := TemplateCallSteps + TemplateCallDepthSteps*depth
			nodes = append(nodes, &parse.ActionNode{
				NodeType: parse.NodeAction, Pos: typed.Pos,
				Pipe: &parse.PipeNode{NodeType: parse.NodePipe, Pos: typed.Pos, Cmds: []*parse.CommandNode{{
					NodeType: parse.NodeCommand, Pos: typed.Pos, Args: []parse.Node{parse.NewIdentifier(callCharge).SetPos(typed.Pos), &parse.NumberNode{
						NodeType: parse.NodeNumber, Pos: typed.Pos, IsInt: true, IsUint: true, IsFloat: true,
						Int64: int64(weight), Uint64: uint64(weight), Float64: float64(weight), Text: fmt.Sprint(weight),
					}},
				}}},
			})
		}
		nodes = append(nodes, node)
	}
	list.Nodes = nodes
	step := parse.NewIdentifier(stepCheck).SetPos(list.Pos)
	list.Nodes = append([]parse.Node{&parse.ActionNode{
		NodeType: parse.NodeAction, Pos: list.Pos,
		Pipe: &parse.PipeNode{NodeType: parse.NodePipe, Pos: list.Pos, Cmds: []*parse.CommandNode{{
			NodeType: parse.NodeCommand, Pos: list.Pos, Args: []parse.Node{step},
		}}},
	}}, list.Nodes...)
}

// tickPipe appends a function to pipe that returns its value unchanged and
// charges the budget for the pipeline: the number of nodes it holds, so the
// work of a long argument list or pipe chain is paid for by its length.
func tickPipe(pipe *parse.PipeNode, name string) {
	if pipe == nil {
		return
	}
	weight := countPipe(pipe)
	pipe.Cmds = append(pipe.Cmds, &parse.CommandNode{
		NodeType: parse.NodeCommand, Pos: pipe.Pos,
		Args: []parse.Node{parse.NewIdentifier(name).SetPos(pipe.Pos), &parse.NumberNode{
			NodeType: parse.NodeNumber, Pos: pipe.Pos, IsInt: true, IsUint: true, IsFloat: true,
			Int64: int64(weight), Uint64: uint64(weight), Float64: float64(weight), Text: fmt.Sprint(weight),
		}},
	})
}

// countPipe is the number of nodes of a pipeline: each command, each argument,
// each element of a field or variable chain, and everything inside a
// parenthesised pipeline.
func countPipe(pipe *parse.PipeNode) int {
	count := 1 + len(pipe.Decl)
	for _, cmd := range pipe.Cmds {
		count++
		for _, arg := range cmd.Args {
			count += countNode(arg)
		}
	}
	return count
}

func countNode(node parse.Node) int {
	switch typed := node.(type) {
	case *parse.PipeNode:
		return countPipe(typed)
	case *parse.FieldNode:
		return 1 + len(typed.Ident)
	case *parse.VariableNode:
		return 1 + len(typed.Ident)
	case *parse.ChainNode:
		return 1 + len(typed.Field) + countNode(typed.Node)
	default:
		return 1
	}
}

// ExecuteBudgeted runs a freshly parsed template against data on budget,
// printing at most maxBytes bytes. It rewrites the template, so a template is
// run once. It charges steps and the text its comparisons read, as
// ExecuteCheckedWithin does, but adds no nil check, so what the template prints
// is exactly what text/template prints. A condition is run this way: it prints
// a word, and the work it does is the only thing about it that needs a bound.
func ExecuteBudgeted(budget *RenderBudget, tmpl *template.Template, data map[string]any, maxBytes int) (string, error) {
	funcs := budget.funcs()
	funcs[printCharge] = budget.chargePrint
	tmpl.Funcs(funcs)
	guardPrints(tmpl, false)
	buf := CappedBuffer{Max: maxBytes, Budget: budget}
	if err := tmpl.Execute(&buf, data); err != nil {
		if errors.Is(err, ErrRenderBudget) {
			err = fmt.Errorf("%w (at most %d steps and %d MiB of text work)", ErrRenderBudget, budget.limitSteps, budget.limitBytes>>20)
		}
		return "", err
	}
	return buf.String(), nil
}
