package dsl

import (
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"reflect"
	"strings"
	"sync"
	"text/template"
)

// RenderBudget is the work one rendered document may do, shared by all of its
// templates: loop steps and bytes of text work. text/template cannot be
// cancelled and a loop that prints nothing never meets the output cap, so this
// is what ends a template that spins, that sorts a large map again and again,
// or that builds a huge string without printing it.
//
// It is deterministic: a budget is spent by what a template does, never by the
// clock, so a template fails the same way on every host. Each charge is an
// upper bound of the work, taken before the work is done. A budget is for one
// render and one goroutine.
type RenderBudget struct {
	steps int
	bytes int64
	// printed is what the templates of the document may still print in all.
	printed int64
	// limitSteps and limitBytes are what the budget started with, for the
	// message of a refusal.
	limitSteps int
	limitBytes int64
	// cmpWeight is the steps one comparison operand costs: each pair runs a
	// helper template, which takes far longer than a step of ordinary work.
	cmpWeight int
}

// NewRenderBudget returns a full budget: MaxRenderSteps and MaxRenderWorkBytes.
func NewRenderBudget() *RenderBudget {
	return &RenderBudget{steps: MaxRenderSteps, bytes: MaxRenderWorkBytes, printed: MaxRenderedBytes, limitSteps: MaxRenderSteps, limitBytes: MaxRenderWorkBytes, cmpWeight: DocumentComparisonWeight}
}

func (b *RenderBudget) step() (string, error) {
	b.steps--
	if b.steps < 0 {
		return "", ErrRenderBudget
	}
	return "", nil
}

// callCharge charges one call of a template.
func (b *RenderBudget) callCharge(weight int) (string, error) {
	b.steps -= weight
	if b.steps < 0 {
		return "", ErrRenderBudget
	}
	return "", nil
}

// tick counts the weight of a pipeline in steps and returns its value
// unchanged.
func (b *RenderBudget) tick(weight int, v any) (any, error) {
	b.steps -= weight
	if b.steps < 0 {
		return nil, ErrRenderBudget
	}
	return v, nil
}

// built is the result of a text builtin: it may not be longer than
// MaxBuiltStringBytes, so that a comparison or a copy of any string a template
// holds costs a bounded amount.
func built(s string, err error) (string, error) {
	if err == nil && len(s) > MaxBuiltStringBytes {
		return "", ErrRenderBudget
	}
	return s, err
}

// BuiltString applies the cap on the strings a template builds to a function of the caller's.
func BuiltString(s string, err error) (string, error) { return built(s, err) }

// Spend takes n bytes of work, or fails before the work is done.
func (b *RenderBudget) Spend(n int64) error {
	if n < 0 || n > b.bytes {
		b.bytes = -1
		return ErrRenderBudget
	}
	b.bytes -= n
	return nil
}

// ValueBytes is an upper bound of the text a value can become in any text
// builtin, `%#v` included: five times each string, a fixed amount per node.
// It stops walking once the bound passes what the budget has left, and then
// returns more than it has left, so the walk costs at most the budget.
func (b *RenderBudget) ValueBytes(v any) int64 {
	return valueBytes(reflect.ValueOf(v), b.bytes+1)
}

// nodeBytes is what a node can print as at most, apart from a float: a
// 64-bit integer under %#b is 67 bytes.
const nodeBytes = 70

// floatBytes and complexBytes are the longest a float64 and a complex128 print
// (`%f` of 1e308 is 316 bytes).
const (
	floatBytes   = 330
	complexBytes = 660
)

func valueBytes(v reflect.Value, limit int64) int64 {
	if !v.IsValid() {
		return nodeBytes
	}
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return nodeBytes
		}
		return valueBytes(v.Elem(), limit)
	case reflect.String:
		return 48 + 5*int64(v.Len())
	case reflect.Slice, reflect.Array:
		total := int64(nodeBytes)
		for i := 0; i < v.Len() && total <= limit; i++ {
			total += valueBytes(v.Index(i), limit-total)
		}
		return total
	case reflect.Map:
		total := int64(nodeBytes)
		iter := v.MapRange()
		for iter.Next() && total <= limit {
			total += valueBytes(iter.Key(), limit-total) + valueBytes(iter.Value(), limit-total)
		}
		return total
	case reflect.Struct:
		total := int64(nodeBytes)
		for i := 0; i < v.NumField() && total <= limit; i++ {
			total += valueBytes(v.Field(i), limit-total)
		}
		return total
	case reflect.Float32, reflect.Float64:
		return floatBytes
	case reflect.Complex64, reflect.Complex128:
		return complexBytes
	default:
		return nodeBytes
	}
}

// printedBytes is the cost of printing a value of the JSON kinds with %v (or,
// with bad, with a verb that is not the number's own, as a comparison's error
// does): at least the bytes it prints, string as itself, a float at most 24,
// any other scalar at most 20, and for each element a floor of listElementBytes,
// or mapEntryBytes for a map's, which stands for the time fmt spends on a node
// and, in a map, on sorting its keys. Time, not text, is what a print costs a
// condition, which cannot be cancelled. A pointer below the top level, which
// JSON data never holds, is not charged what it prints. It walks no further
// than limit, as valueBytes does; valueBytes is the bound for the text builtins,
// whose verbs can print a value far longer.
func printedBytes(v reflect.Value, limit int64, bad bool) int64 {
	if !v.IsValid() {
		return 10
	}
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return 10
		}
		return 1 + printedBytes(v.Elem(), limit, bad)
	case reflect.String:
		return int64(v.Len())
	case reflect.Slice, reflect.Array:
		total := int64(2)
		for i := 0; i < v.Len() && total <= limit; i++ {
			total += listElementBytes + printedBytes(v.Index(i), limit-total, bad)
		}
		return total
	case reflect.Map:
		total := int64(5)
		iter := v.MapRange()
		for iter.Next() && total <= limit {
			total += mapEntryBytes + printedBytes(iter.Key(), limit-total, bad) + printedBytes(iter.Value(), limit-total, bad)
		}
		return total
	case reflect.Struct:
		total := int64(2)
		for i := 0; i < v.NumField() && total <= limit; i++ {
			total += listElementBytes + printedBytes(v.Field(i), limit-total, bad)
		}
		return total
	case reflect.Float32, reflect.Float64:
		if bad {
			return badVerbBytes
		}
		return 24
	case reflect.Complex64, reflect.Complex128:
		if bad {
			return 2 * badVerbBytes
		}
		return 48
	default:
		if bad {
			return badVerbBytes
		}
		return 20
	}
}

// listElementBytes and mapEntryBytes are what each element of a printed list
// and each entry of a printed map costs besides its text: measured, fmt takes
// about 0.1 us for a list element and about 1 us for a map entry, which it
// sorts, and the budget charges one byte of work for about 8 ns.
const (
	listElementBytes = 12
	mapEntryBytes    = 100 // a sort costs more per entry as n grows: 36k entries measured 8.7 ns per byte charged
)

// badVerbBytes is the most a number takes under a verb that is not its own,
// as `%!s(float64=-1.7976931348623157e+308)`: a comparison's error formats its
// operands with %s.
const badVerbBytes = 40

// leaves counts the scalars in v, up to limit: fmt applies a verb's width and
// precision to each of them.
func leaves(v reflect.Value, limit int64) int64 {
	if !v.IsValid() {
		return 1
	}
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return 1
		}
		return leaves(v.Elem(), limit)
	case reflect.Slice, reflect.Array:
		var total int64
		for i := 0; i < v.Len() && total <= limit; i++ {
			total += leaves(v.Index(i), limit-total)
		}
		return max(total, 1)
	case reflect.Map:
		var total int64
		iter := v.MapRange()
		for iter.Next() && total <= limit {
			total += leaves(iter.Key(), limit-total) + leaves(iter.Value(), limit-total)
		}
		return max(total, 1)
	default:
		return 1
	}
}

// argsBytes is the cost of args: the sum, and the largest one.
func (b *RenderBudget) argsBytes(args []any) (sum, largest int64) {
	for _, a := range args {
		n := b.ValueBytes(a)
		sum += n
		if n > largest {
			largest = n
		}
		if sum > b.bytes {
			return sum, largest
		}
	}
	return sum, largest
}

// funcs returns the functions the guard puts in every template: the step
// function, the range charge, and print, printf, println, html, js and
// urlquery, which replace the builtins of those names (a function of the
// template's own is found before a builtin). Each charges what it would build
// before building it.
func (b *RenderBudget) funcs() template.FuncMap {
	m := b.baseFuncs()
	m["index"] = b.index
	return m
}

func (b *RenderBudget) baseFuncs() template.FuncMap {
	return template.FuncMap{
		stepCheck:  b.step,
		tickCheck:  b.tick,
		rangeCheck: b.rangeCharge,
		callCharge: b.callCharge,
		"print": func(args ...any) (string, error) {
			sum, _ := b.argsBytes(args)
			if err := b.Spend(sum); err != nil {
				return "", err
			}
			return built(fmt.Sprint(args...), nil)
		},
		"println": func(args ...any) (string, error) {
			sum, _ := b.argsBytes(args)
			if err := b.Spend(sum); err != nil {
				return "", err
			}
			return built(fmt.Sprintln(args...), nil)
		},
		"printf": func(format string, args ...any) (string, error) {
			sum, largest := b.argsBytes(args)
			verbs, widths := scanFormat(format)
			if sum > b.bytes {
				b.bytes = -1
				return "", ErrRenderBudget
			}
			// Every scalar costs at least 48 bytes in ValueBytes, so the walk
			// never counts more than the budget already paid for.
			var most int64 = 1
			for _, a := range args {
				most = max(most, leaves(reflect.ValueOf(a), b.bytes/48+1))
			}
			if widths > math.MaxInt32*math.MaxInt32/most { // pads each scalar of a slice or a map
				b.bytes = -1
				return "", ErrRenderBudget
			}
			widths *= most
			// Each verb may print any argument (%[1]s reuses one) and the
			// arguments no verb takes print once more, as %!(EXTRA ...).
			cost := int64(len(format)) + widths + sum
			if verbs > 0 && largest > (b.bytes-cost)/verbs {
				b.bytes = -1
				return "", ErrRenderBudget
			}
			if err := b.Spend(cost + verbs*largest); err != nil {
				return "", err
			}
			return built(fmt.Sprintf(format, args...), nil)
		},
		"eq":       b.comparison("eq"),
		"ne":       b.comparison("ne"),
		"lt":       b.comparison("lt"),
		"le":       b.comparison("le"),
		"gt":       b.comparison("gt"),
		"ge":       b.comparison("ge"),
		"html":     b.escaper(template.HTMLEscaper),
		"js":       b.escaper(template.JSEscaper),
		"urlquery": b.escaper(template.URLQueryEscaper),
	}
}

func (b *RenderBudget) escaper(escape func(args ...any) string) func(args ...any) (string, error) {
	return func(args ...any) (string, error) {
		sum, _ := b.argsBytes(args)
		if err := b.Spend(sum + sum/5); err != nil { // js writes up to six bytes for one; the walk counts five
			return "", err
		}
		return built(escape(args...), nil)
	}
}

// comparison replaces a comparison builtin: it charges cmpWeight steps for each
// operand and the length of each string operand, which the builtin reads in
// full, then runs the builtin itself.
func (b *RenderBudget) comparison(name string) func(args ...any) (bool, error) {
	return func(args ...any) (bool, error) {
		b.steps -= len(args) * b.cmpWeight
		if b.steps < 0 {
			return false, ErrRenderBudget
		}
		var size int64
		// eq and ne format an operand into their error only when they cannot
		// compare a pair, and a pair with a nil in it always compares. eq
		// compares its first operand with each of the others in turn, so each
		// pair is judged alone: the first operand is formatted if some other
		// operand is not nil, and any other operand if it and the first are not.
		formats := name == "eq" || name == "ne"
		if formats {
			formats = false
			if len(args) > 0 && args[0] != nil {
				for _, a := range args[1:] {
					if a != nil {
						formats = true
					}
				}
			}
		}
		for i, a := range args {
			size += b.operandBytes(a, formats && (i == 0 || a != nil), true, b.bytes-size+1)
			if size > b.bytes {
				return false, ErrRenderBudget
			}
		}
		if name == "le" || name == "gt" {
			// le compares for less and then for equal, and gt is not le, so both
			// read their strings twice; ge is not lt, which reads them once.
			size *= 2
		}
		if err := b.Spend(size); err != nil {
			return false, err
		}
		return compare(name, args)
	}
}

// operandBytes is what a comparison or a print can read or format of one
// operand, walking no further than limit. A string kind, json.Number included,
// is read in full. A map, slice, array, struct or pointer costs what it prints
// as (printedBytes) when the caller says it will be formatted, as in an error
// naming it.
func (b *RenderBudget) operandBytes(a any, formatted, bad bool, limit int64) int64 {
	rv := reflect.ValueOf(a)
	switch rv.Kind() {
	case reflect.String:
		return int64(rv.Len())
	case reflect.Map, reflect.Slice, reflect.Array, reflect.Struct, reflect.Pointer:
		if formatted {
			return printedBytes(rv, limit, bad)
		}
	}
	return 0
}

// chargePrint is appended to every printing pipeline of a condition, and of a
// document through the nil check: fmt
// formats and sorts a whole map before the output cap sees a byte of it.
func (b *RenderBudget) chargePrint(v any) (any, error) {
	if rv := reflect.ValueOf(v); rv.Kind() != reflect.String {
		if err := b.Spend(b.operandBytes(v, true, false, b.bytes+1)); err != nil {
			return nil, err
		}
	}
	return v, nil
}

// compare runs text/template's own comparison on at most two operands, so the
// semantics stay its own, through a template that holds only the call with the
// operands as its data. Only the arities 0, 1 and 2 have a template, so what an
// author writes cannot grow the cache. A comparison of more operands is eq's
// own loop, the first operand against each of the others in order, and any
// other comparison with more is the arity error the builtin gives.
func compare(name string, args []any) (bool, error) {
	if name != "eq" && len(args) != 2 {
		return false, fmt.Errorf("wrong number of args for %s: want 2 got %d", name, len(args))
	}
	if name == "eq" && len(args) == 0 {
		return false, errors.New("wrong number of args for eq: want at least 1 got 0")
	}
	if len(args) > 2 {
		for _, other := range args[1:] {
			equal, err := compare(name, []any{args[0], other})
			if err != nil || equal {
				return equal, err
			}
		}
		return false, nil
	}
	tmpl := comparisonTemplate(name, len(args))
	var out strings.Builder
	if err := tmpl.Execute(&out, args); err != nil {
		// The error names the helper's own template; keep only the builtin's
		// message, which is what the author's template gets from the builtin.
		msg := err.Error()
		if i := strings.LastIndex(msg, "error calling "+name+": "); i >= 0 {
			msg = msg[i+len("error calling "+name+": "):]
		}
		return false, errors.New(shorten(msg))
	}
	return out.String() == "true", nil
}

func comparisonTemplate(name string, arity int) *template.Template {
	compareMu.Lock()
	defer compareMu.Unlock()
	if tmpl := compareTemplates[name][arity]; tmpl != nil {
		return tmpl
	}
	var sb strings.Builder
	sb.WriteString("{{" + name)
	for i := 0; i < arity; i++ {
		fmt.Fprintf(&sb, " (index . %d)", i)
	}
	sb.WriteString("}}")
	tmpl := template.Must(template.New(name).Parse(sb.String()))
	if compareTemplates[name] == nil {
		compareTemplates[name] = map[int]*template.Template{}
	}
	compareTemplates[name][arity] = tmpl
	return tmpl
}

var (
	compareMu        sync.Mutex
	compareTemplates = map[string]map[int]*template.Template{}
)

// rangeCharge is appended to every range's pipeline. text/template sorts the
// keys of a map before the first pass and copies nothing else, but the sort is
// work whether or not a pass follows, so the range pays for the length of what
// it ranges over. The value passes through unchanged.
func (b *RenderBudget) rangeCharge(weight int, v any) (any, error) {
	if _, err := b.tick(weight, nil); err != nil {
		return nil, err
	}
	rv := reflect.ValueOf(v)
	var cost int64
	switch rv.Kind() {
	case reflect.Map:
		// The sort compares keys: n log n of them, each as long as its key.
		var keyBytes int64
		iter := rv.MapRange()
		for iter.Next() {
			if k := iter.Key(); k.Kind() == reflect.String {
				keyBytes += int64(k.Len())
			}
			if keyBytes > b.bytes {
				break
			}
		}
		cost = 16*int64(rv.Len()) + keyBytes*int64(bits.Len(uint(rv.Len())))
	case reflect.Slice, reflect.Array, reflect.String:
		cost = 16 * int64(rv.Len())
	}
	if err := b.Spend(cost); err != nil {
		return nil, err
	}
	return v, nil
}

// scanFormat returns how many verbs a printf format can hold and the most its
// widths and precisions can pad. It does not parse the format as fmt does,
// which a malformed format could use to hide a width: every '%' counts as a
// verb, and every run of digits and every '*' counts as a width, each up to
// fmt's own limit per number (a little over 1e7). Both over-count a format
// with literal digits, which costs a few bytes of budget, never a refusal.
func scanFormat(format string) (verbs, widths int64) {
	const perNumber = 10_000_009
	var number int64
	inNumber := false
	for i := 0; i < len(format); i++ {
		c := format[i]
		if c == '%' {
			verbs++
		}
		if c == '*' {
			widths += perNumber
		}
		if c >= '0' && c <= '9' {
			number = min(number*10+int64(c-'0'), perNumber)
			inNumber = true
			continue
		}
		if inNumber {
			widths += number
			number, inNumber = 0, false
		}
	}
	if inNumber {
		widths += number
	}
	// A complex number pads its real and its imaginary part each.
	return verbs, 2 * widths
}

// NewConditionBudget returns the budget of one condition: MaxConditionSteps and
// MaxConditionWorkBytes, printing at most MaxConditionOutputBytes.
func NewConditionBudget() *RenderBudget {
	return &RenderBudget{
		steps: MaxConditionSteps, bytes: MaxConditionWorkBytes, printed: MaxConditionOutputBytes,
		limitSteps: MaxConditionSteps, limitBytes: MaxConditionWorkBytes,
		cmpWeight: ConditionComparisonWeight,
	}
}

// shorten cuts a builtin's message, which can quote a whole operand, to what a
// reader can use.
func shorten(msg string) string {
	const most = 256
	if len(msg) > most {
		return strings.ToValidUTF8(msg[:most], "") + "..."
	}
	return msg
}

// indexCall is the data of an index helper template: the operands in, the
// value out.
type indexCall struct {
	Args []any
	out  any
}

// Set records the value the helper's index call returned.
func (c *indexCall) Set(v any) string { c.out = v; return "" }

// indexValue is text/template's own index, run through a template that holds
// only the call, one key at a time, so the semantics stay its own.
func indexValue(args []any) (any, error) {
	if len(args) == 0 {
		return nil, errors.New("wrong number of args for index: want at least 1 got 0")
	}
	if len(args) == 1 && args[0] == nil {
		return nil, errors.New("index of untyped nil")
	}
	cur := args[0]
	for _, key := range args[1:] {
		call := &indexCall{Args: []any{cur, key}}
		if err := indexTemplate().Execute(io.Discard, call); err != nil {
			msg := err.Error()
			if i := strings.LastIndex(msg, "error calling index: "); i >= 0 {
				msg = msg[i+len("error calling index: "):]
			}
			return nil, errors.New(shorten(msg))
		}
		cur = call.out
	}
	return cur, nil
}

var indexTemplateOnce = sync.OnceValue(func() *template.Template {
	return template.Must(template.New("index").Parse("{{ .Set (index (index .Args 0) (index .Args 1)) }}"))
})

func indexTemplate() *template.Template { return indexTemplateOnce() }

// index replaces the builtin: it charges a step for each operand and the length
// of each string key, which a map lookup hashes in full.
func (b *RenderBudget) index(args ...any) (any, error) {
	b.steps -= len(args) * b.cmpWeight
	if b.steps < 0 {
		return nil, ErrRenderBudget
	}
	var size int64
	for _, a := range args[min(1, len(args)):] {
		if rv := reflect.ValueOf(a); rv.Kind() == reflect.String {
			size += int64(rv.Len())
		}
	}
	if err := b.Spend(size); err != nil {
		return nil, err
	}
	return indexValue(args)
}

// MaxRunConditionSteps and MaxRunConditionWorkBytes are the work all the
// conditions of one run, in one stretch of the run's code, may do together.
// Each condition has its own limits too (MaxConditionSteps), but a stage of
// thousands of tasks can each stay within theirs and still hold the workflow
// thread past the deadlock detector's second: a condition's text is run by
// workflow code that cannot be cancelled, so the run's conditions share a
// pool, as a document's templates share a budget.
const (
	MaxRunConditionSteps     = 1 << 20
	MaxRunConditionWorkBytes = 32 << 20
)

// ConditionParseWeight is the text work one byte of a condition costs the
// pool when the condition is parsed to run: parsing is far slower per byte
// than the work a step does.
const ConditionParseWeight = 32

// ConditionPool is what the conditions of one run may still do in all. It is
// not safe for concurrent use: a run's conditions are evaluated one at a
// time, in workflow code.
type ConditionPool struct {
	steps int
	bytes int64
	// checked remembers each condition text's CheckConditionText verdict and
	// whether it reads the run: a stage of tasks that alias one condition is
	// checked once.
	checked map[string]conditionVerdict
}

type conditionVerdict struct {
	err      error
	readsRun bool
}

// Check is CheckConditionText, remembered per text, and whether the condition
// reads .run.
func (p *ConditionPool) Check(text string) (readsRun bool, err error) {
	if v, ok := p.checked[text]; ok {
		return v.readsRun, v.err
	}
	// The checks parse the text twice, before anything runs.
	if err := p.ChargeParse(text, 2); err != nil {
		return false, err
	}
	v := conditionVerdict{err: CheckConditionText(text)}
	if v.err == nil {
		v.readsRun = ReadsRunRoot(text)
	}
	if p.checked == nil {
		p.checked = map[string]conditionVerdict{}
	}
	p.checked[text] = v
	return v.readsRun, v.err
}

// ChargeParse takes ConditionParseWeight bytes of text work for each byte of
// text, for each of parses parses, from the pool, and refuses with
// ErrRenderBudget when it has not got it.
func (p *ConditionPool) ChargeParse(text string, parses int) error {
	if !strings.Contains(text, "{{") {
		return nil
	}
	p.bytes -= int64(len(text)) * ConditionParseWeight * int64(parses)
	if p.bytes < 0 {
		return ErrRenderBudget
	}
	return nil
}

// NewConditionPool returns a full pool.
func NewConditionPool() *ConditionPool {
	return &ConditionPool{steps: MaxRunConditionSteps, bytes: MaxRunConditionWorkBytes}
}

// Budget returns a budget for one condition: its own limits, cut to what the
// pool has left. A dry pool gives a budget that refuses its first step.
func (p *ConditionPool) Budget() *RenderBudget {
	b := NewConditionBudget()
	b.steps, b.limitSteps = min(b.steps, max(p.steps, 0)), min(b.limitSteps, max(p.steps, 0))
	b.bytes, b.limitBytes = min(b.bytes, max(p.bytes, 0)), min(b.limitBytes, max(p.bytes, 0))
	return b
}

// Dry reports whether the pool has no steps or no text work left.
func (p *ConditionPool) Dry() bool { return p.steps <= 0 || p.bytes <= 0 }

// Spend takes from the pool what b used. A budget that ran out spends all it
// was given.
func (p *ConditionPool) Spend(b *RenderBudget) {
	p.steps -= b.limitSteps - max(b.steps, 0)
	p.bytes -= b.limitBytes - max(b.bytes, 0)
}
