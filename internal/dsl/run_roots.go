package dsl

import (
	"fmt"
	"sort"
	"strings"
	"text/template/parse"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// The run context as templates read it (docs/DSL.md, "The run and the
// task"): .run is the run's id, Orkflow, times, origin and composed lineage,
// .task the task's own attempt facts. Both have a closed key set, the keys
// task.json spells (docs/OCI_ACTIVITY_CONTRACT.md §3.2). A key that does not
// apply to a run is present and nil, so `{{ with .run.parent }}…{{ end }}`
// works under missingkey=error, and a key outside the set is refused when the
// Orkflow is validated.

// keyNode is one level of a closed key set; a nil node is a value.
type keyNode map[string]keyNode

var (
	orkflowKeys      = keyNode{"name": nil, "version": nil, "definitionDigest": nil}
	dataIntervalKeys = keyNode{"start": nil, "end": nil, "startUtc": nil, "endUtc": nil, "startDate": nil, "endDate": nil}
	scheduleKeys     = keyNode{"nominalTime": nil, "nominalTimeLocal": nil, "firedAt": nil, "kind": nil,
		"timeZone": nil, "dataInterval": dataIntervalKeys, "dataIntervalAbsent": nil}
	originKeys = keyNode{"kind": nil, "id": nil, "reference": nil, "description": nil, "principal": nil,
		"principalVerified": nil, "schedule": scheduleKeys}
	runKeys = keyNode{
		"id": nil, "namespace": nil, "orkflow": orkflowKeys,
		"createdAt": nil, "startedAt": nil, "deadline": nil,
		"origin": originKeys,
		"parent": {"runId": nil, "taskId": nil, "orkflow": orkflowKeys},
		"root":   {"runId": nil, "orkflow": orkflowKeys, "origin": originKeys},
	}
	taskKeys = keyNode{"id": nil, "pool": nil, "attempt": nil, "ownAttempt": nil, "maxAttempts": nil,
		"scheduledAt": nil, "attemptStartedAt": nil}
	// conditionRunKeys is what a condition reads of .run: what started the
	// run, its schedule fire and its two times. No text a caller chose, no id
	// and no lineage, so whoever starts a run can never steer which of its
	// tasks run (RunOrigin, proto/orkstack/v1/run.proto).
	conditionRunKeys = keyNode{"createdAt": nil, "startedAt": nil,
		"origin": {"kind": nil, "schedule": scheduleKeys}}
)

const conditionRunSentence = "a condition reads only .run.origin.kind, .run.origin.schedule, " +
	".run.createdAt and .run.startedAt: what a caller chose, the run's ids and its lineage never decide " +
	"which tasks run"

// RunTemplateView is .run as a template reads it: run, a decoded object
// spelled as task.json's run, projected onto the closed key set. Keys outside
// the set are dropped and keys absent from run are present and nil. Pure.
func RunTemplateView(run map[string]any) map[string]any { return project(runKeys, run) }

// TaskTemplateView is .task as a template reads it, from task.json's task.
func TaskTemplateView(task map[string]any) map[string]any { return project(taskKeys, task) }

// ConditionRunView is .run as a condition reads it: only the keys a
// condition may read, so no template spelling can reach the rest.
func ConditionRunView(run map[string]any) map[string]any { return project(conditionRunKeys, run) }

func project(keys keyNode, from map[string]any) map[string]any {
	out := make(map[string]any, len(keys))
	for k, sub := range keys {
		v, ok := from[k]
		switch {
		case !ok || v == nil:
			out[k] = nil
		case sub == nil:
			out[k] = v
		default:
			m, isMap := v.(map[string]any)
			if !isMap {
				out[k] = nil
				continue
			}
			out[k] = project(sub, m)
		}
	}
	return out
}

// Rule 67: .run and .task are read only through their closed key set, and a
// condition only through conditionRunKeys.
//
// checkRunRoot is the key rule for one read of .run or .task: keys are the
// literal keys after the root, in order. An Orker-rendered with: reads every
// key of both; an engine-rendered template reads .run only; a condition reads
// conditionRunKeys only.
func (c *templateChecker) checkRunRoot(path, root string, keys []string) error {
	if c.refs != nil {
		return nil
	}
	tree := runKeys
	switch {
	case root == "task" && c.condition:
		return c.refuseAt(path, fmt.Errorf("task %q: %s: .task is not available in a condition — a "+
			"condition is evaluated by the engine before any attempt exists", c.taskID, path))
	case root == "task" && c.engine:
		return c.refuseAt(path, fmt.Errorf("task %q: %s: .task is not available here — a task's attempt "+
			"exists only where an Orker runs it, and %s", c.taskID, path, c.engineWhat))
	case root == "task":
		tree = taskKeys
	}
	condition := c.condition && root == "run"
	if condition && (len(keys) == 0 || (len(keys) == 1 && keys[0] == "origin")) {
		// .run or .run.origin whole would print a map of which a condition
		// may read only part.
		return c.refuseAt(path, fmt.Errorf("task %q: %s: .%s: %s", c.taskID, path,
			strings.Join(append([]string{root}, keys...), "."), conditionRunSentence))
	}
	node, at := tree, "."+root
	for i, k := range keys {
		if node == nil {
			return c.refuseAt(path, fmt.Errorf("task %q: %s: %s is a value and has no key %q",
				c.taskID, path, at, k))
		}
		sub, ok := node[k]
		if !ok {
			return c.refuseAt(path, fmt.Errorf("task %q: %s: %s.%s is not a key of %s; the keys are %s",
				c.taskID, path, at, k, at, keyList(node)))
		}
		if condition && !conditionAllows(keys[:i+1]) {
			return c.refuseAt(path, fmt.Errorf("task %q: %s: %s.%s: %s", c.taskID, path, at, k, conditionRunSentence))
		}
		node, at = sub, at+"."+k
	}
	return nil
}

// conditionAllows reports whether keys (after .run) stay inside what a
// condition may read.
func conditionAllows(keys []string) bool {
	node := conditionRunKeys
	for _, k := range keys {
		if node == nil {
			return true
		}
		sub, ok := node[k]
		if !ok {
			return false
		}
		node = sub
	}
	return true
}

func keyList(node keyNode) string {
	keys := make([]string, 0, len(node))
	for k := range node {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return strings.Join(keys, ", ")
}

// literalKeys is the run of string-literal arguments args starts with.
func literalKeys(args []parse.Node) []string {
	var out []string
	for _, a := range args {
		s, ok := a.(*parse.StringNode)
		if !ok {
			break
		}
		out = append(out, s.Text)
	}
	return out
}

// RunRootUse is where a definition's templates read .run or .task: Orker is
// a with: an Orker renders, Engine a template the engine renders (a
// condition, a composed task's with:, outputs:).
type RunRootUse struct {
	Orker, Engine bool
}

// RunRootsUsed is where wf's templates read the run context. A template that
// does not parse reads nothing here; validation refuses it. Pure.
func RunRootsUsed(wf *orkstackv1.Orkflow) RunRootUse {
	var use RunRootUse
	for _, t := range wf.GetTasks() {
		if len(runReadsAt(t.GetCondition())) > 0 {
			use.Engine = true
		}
		if len(runReadsIn(t.GetWith().AsMap())) > 0 {
			if composed(t) {
				use.Engine = true
			} else {
				use.Orker = true
			}
		}
	}
	for _, text := range wf.GetOutputs() {
		if len(runReadsAt(text)) > 0 {
			use.Engine = true
		}
	}
	return use
}

// composed reports whether t is a composed task, whose with: the engine
// renders.
func composed(t *orkstackv1.Task) bool {
	return t.GetOrkflow() != nil || strings.HasPrefix(t.GetUses(), "orkflow:")
}

// ReadsRunRoot reports whether any string leaf of value reads .run or .task.
func ReadsRunRoot(value any) bool { return len(runReadsIn(value)) > 0 }

// runRead is one read of .run or .task: its root and literal keys, and
// whether its action prints it unquoted (output, and not passed through sh).
type runRead struct {
	path     []string
	unquoted bool
}

func (r runRead) dotted() string { return "." + strings.Join(r.path, ".") }

// runReadsIn is every read of .run or .task in the string leaves of value.
func runReadsIn(value any) []runRead {
	switch typed := value.(type) {
	case string:
		return runReadsAt(typed)
	case map[string]any:
		keys := make([]string, 0, len(typed))
		for k := range typed {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var out []runRead
		for _, k := range keys {
			out = append(out, runReadsIn(typed[k])...)
		}
		return out
	case map[string]string:
		keys := make([]string, 0, len(typed))
		for k := range typed {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var out []runRead
		for _, k := range keys {
			out = append(out, runReadsAt(typed[k])...)
		}
		return out
	case []any:
		var out []runRead
		for _, item := range typed {
			out = append(out, runReadsIn(item)...)
		}
		return out
	}
	return nil
}

// runReadsAt is every read of .run or .task in one template text, walked as
// the checker walks it: dot rebound inside with and range bodies.
func runReadsAt(text string) []runRead {
	if !strings.Contains(text, "{{") {
		return nil
	}
	tmpl, err := Parse("run-reads", text)
	if err != nil {
		return nil
	}
	var out []runRead
	for _, t := range tmpl.Templates() {
		if t.Tree == nil || t.Tree.Root == nil {
			continue
		}
		collectRunReads(t.Tree.Root, t.Name() != tmpl.Name(), false, &out)
	}
	return out
}

// collectRunReads walks node; printed says node is part of an action's
// pipeline whose value is printed without sh.
func collectRunReads(node parse.Node, rebound, printed bool, out *[]runRead) {
	switch n := node.(type) {
	case *parse.ListNode:
		if n == nil {
			return
		}
		for _, child := range n.Nodes {
			collectRunReads(child, rebound, printed, out)
		}
	case *parse.ActionNode:
		collectRunReads(n.Pipe, rebound, len(n.Pipe.Decl) == 0 && !endsInSh(n.Pipe), out)
	case *parse.PipeNode:
		if n == nil {
			return
		}
		for _, cmd := range n.Cmds {
			collectRunReads(cmd, rebound, printed, out)
		}
	case *parse.CommandNode:
		if root, keys, ok := indexRunRead(n, rebound); ok {
			if root == "run" || root == "task" {
				*out = append(*out, runRead{path: append([]string{root}, keys...), unquoted: printed})
			}
			for _, a := range n.Args[2:] {
				collectRunReads(a, rebound, false, out)
			}
			return
		}
		for _, a := range n.Args {
			collectRunReads(a, rebound, printed, out)
		}
	case *parse.FieldNode:
		if !rebound && len(n.Ident) > 0 && isRunRoot(n.Ident[0]) {
			*out = append(*out, runRead{path: n.Ident, unquoted: printed})
		}
	case *parse.VariableNode:
		if len(n.Ident) > 1 && n.Ident[0] == "$" && isRunRoot(n.Ident[1]) {
			*out = append(*out, runRead{path: n.Ident[1:], unquoted: printed})
		}
	case *parse.ChainNode:
		collectRunReads(n.Node, rebound, printed, out)
	case *parse.IfNode:
		collectRunReads(n.Pipe, rebound, false, out)
		collectRunReads(n.List, rebound, printed, out)
		collectRunReads(n.ElseList, rebound, printed, out)
	case *parse.WithNode:
		collectRunReads(n.Pipe, rebound, false, out)
		collectRunReads(n.List, withBodyRebound(n.Pipe, rebound), printed, out)
		collectRunReads(n.ElseList, rebound, printed, out)
	case *parse.RangeNode:
		collectRunReads(n.Pipe, rebound, false, out)
		collectRunReads(n.List, true, printed, out)
		collectRunReads(n.ElseList, rebound, printed, out)
	case *parse.TemplateNode:
		collectRunReads(n.Pipe, rebound, false, out)
	}
}

func isRunRoot(name string) bool { return name == "run" || name == "task" }

// indexRunRead reads an `index` command whose base is the root container
// (. or $) or .run/.task: the root it names and the literal keys after it.
// ok is false for any other command.
func indexRunRead(cmd *parse.CommandNode, rebound bool) (root string, keys []string, ok bool) {
	if len(cmd.Args) < 2 {
		return "", nil, false
	}
	if id, isIdent := cmd.Args[0].(*parse.IdentifierNode); !isIdent || id.Ident != "index" {
		return "", nil, false
	}
	keys = literalKeys(cmd.Args[2:])
	container := false
	switch b := cmd.Args[1].(type) {
	case *parse.FieldNode:
		if rebound || len(b.Ident) != 1 || !isRunRoot(b.Ident[0]) {
			return "", nil, false
		}
		root = b.Ident[0]
	case *parse.VariableNode:
		switch {
		case len(b.Ident) == 2 && b.Ident[0] == "$" && isRunRoot(b.Ident[1]):
			root = b.Ident[1]
		case len(b.Ident) == 1 && b.Ident[0] == "$":
			container = true
		default:
			return "", nil, false
		}
	case *parse.DotNode:
		if rebound {
			return "", nil, false
		}
		container = true
	default:
		return "", nil, false
	}
	if container {
		if len(keys) == 0 || !isRunRoot(keys[0]) {
			return "", nil, false
		}
		root, keys = keys[0], keys[1:]
	}
	return root, keys, true
}

// endsInSh reports whether a pipeline's value is passed through sh last.
func endsInSh(pipe *parse.PipeNode) bool {
	if pipe == nil || len(pipe.Cmds) == 0 {
		return false
	}
	last := pipe.Cmds[len(pipe.Cmds)-1]
	if len(last.Args) == 0 {
		return false
	}
	id, ok := last.Args[0].(*parse.IdentifierNode)
	return ok && id.Ident == "sh"
}

// perRunPaths are the reads whose value differs on every run or attempt, so
// a cached task that templates one never hits; a read of a prefix of one
// (.run whole, .run.origin) reads it too.
var perRunPaths = [][]string{
	{"run", "id"}, {"run", "createdAt"}, {"run", "startedAt"}, {"run", "deadline"},
	{"run", "origin", "id"}, {"run", "origin", "reference"},
	{"run", "origin", "schedule", "firedAt"}, {"run", "origin", "schedule", "nominalTime"},
	{"run", "origin", "schedule", "nominalTimeLocal"},
	{"run", "parent", "runId"}, {"run", "root", "runId"},
	{"run", "root", "origin", "id"}, {"run", "root", "origin", "reference"},
	{"run", "root", "origin", "schedule", "firedAt"}, {"run", "root", "origin", "schedule", "nominalTime"},
	{"run", "root", "origin", "schedule", "nominalTimeLocal"},
	{"task", "attempt"}, {"task", "ownAttempt"}, {"task", "scheduledAt"}, {"task", "attemptStartedAt"},
}

// callerTextKeys are the keys of an origin whose text a caller chose.
var callerTextKeys = map[string]bool{"reference": true, "description": true, "principal": true}

// overlaps reports whether one of a and b is a prefix of the other.
func overlaps(a, b []string) bool {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func perRun(path []string) bool {
	for _, p := range perRunPaths {
		if overlaps(path, p) {
			return true
		}
	}
	return false
}

func readsInterval(path []string) bool {
	for i := 0; i+1 < len(path); i++ {
		if path[i] == "schedule" && path[i+1] == "dataInterval" {
			return true
		}
	}
	return false
}

func readsSchedule(path []string) bool {
	for _, k := range path {
		if k == "schedule" {
			return true
		}
	}
	return false
}

func readsCallerText(path []string) bool {
	for i := 1; i < len(path); i++ {
		if path[i-1] == "origin" && callerTextKeys[path[i]] {
			return true
		}
	}
	return false
}

// ContextWarnings are the run context's apply warnings (docs/DSL.md, "The
// run and the task"), never an ERROR: a cached task whose with: reads a value
// of one run or one attempt, which never hits; in an Orkflow that reads its
// schedule fire anywhere, a cached task that does not template the data
// interval, whose hit reuses another interval's result; and text a caller
// chose printed without sh (AGENTS.md §6). Pure.
func ContextWarnings(wf *orkstackv1.Orkflow) []*orkstackv1.ValidationIssue {
	warn := func(field, message string) *orkstackv1.ValidationIssue {
		return &orkstackv1.ValidationIssue{Field: field, Message: message,
			Severity: orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_WARNING}
	}
	withReads := make([][]runRead, len(wf.GetTasks()))
	scheduled := false
	note := func(reads []runRead) {
		for _, r := range reads {
			scheduled = scheduled || readsSchedule(r.path)
		}
	}
	for i, t := range wf.GetTasks() {
		withReads[i] = runReadsIn(t.GetWith().AsMap())
		note(withReads[i])
		note(runReadsAt(t.GetCondition()))
	}
	for _, text := range wf.GetOutputs() {
		note(runReadsAt(text))
	}
	var issues []*orkstackv1.ValidationIssue
	for i, t := range wf.GetTasks() {
		field := fmt.Sprintf("tasks[%d].with", i)
		if t.GetCache() != nil {
			interval := false
			for _, r := range withReads[i] {
				interval = interval || readsInterval(r.path)
			}
			for _, r := range withReads[i] {
				if perRun(r.path) {
					issues = append(issues, warn(field, fmt.Sprintf("task %q is cached and its with: reads %s, "+
						"which is different on every run or attempt, so its memo key is too and it will never hit; "+
						"read it from task.json instead, or template only what the result depends on",
						t.GetId(), r.dotted())))
					break
				}
			}
			if scheduled && !interval {
				issues = append(issues, warn(field, fmt.Sprintf("task %q is cached and its with: does not template "+
					".run.origin.schedule.dataInterval, so on a scheduled run a hit reuses another interval's result; "+
					"template the interval into its with: so each interval caches apart", t.GetId())))
			}
		}
		if !composed(t) {
			for _, r := range withReads[i] {
				if r.unquoted && readsCallerText(r.path) {
					issues = append(issues, warn(field, fmt.Sprintf("task %q prints %s without sh: it is text "+
						"whoever started the run chose, so quote it as {{ %s | sh }} wherever it can reach a shell",
						t.GetId(), r.dotted(), r.dotted())))
					break
				}
			}
		}
	}
	return issues
}
