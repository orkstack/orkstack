package listfilter

import (
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// Every FilterValueRule the build knows is handled: UNSPECIFIED takes any
// text, every other rule refuses a spelling it does not hold, and a rule the
// build has no case for is refused rather than passed unchecked (N7, L5).
func TestCanonicalValue_EveryValueRuleIsHandled(t *testing.T) {
	for v, name := range orkstackv1.FilterValueRule_name {
		rule := orkstackv1.FilterValueRule(v)
		field := &Field{Path: "x", Kind: KindText, ValueRule: rule}
		_, err := (&Spec{}).canonicalValue(0, field, orkstackv1.FilterOperator_FILTER_OPERATOR_EQUALS, "Not A Name!")
		if rule == orkstackv1.FilterValueRule_FILTER_VALUE_RULE_UNSPECIFIED {
			if err != nil {
				t.Errorf("%s: free text must pass: %v", name, err)
			}
			continue
		}
		if err == nil {
			t.Errorf("%s: %q must be refused", name, "Not A Name!")
		}
	}
	unknown := &Field{Path: "x", Kind: KindText, ValueRule: orkstackv1.FilterValueRule(99)}
	if _, err := (&Spec{}).canonicalValue(0, unknown, orkstackv1.FilterOperator_FILTER_OPERATOR_EQUALS, "anything"); err == nil {
		t.Error("an unknown value rule must be refused")
	}
	// A fragment is held to no rule whatever the field declares.
	if _, err := (&Spec{}).canonicalValue(0, unknown, orkstackv1.FilterOperator_FILTER_OPERATOR_CONTAINS, "any thing"); err != nil {
		t.Errorf("a contains fragment is never held to a rule: %v", err)
	}
}

func TestValuesHelp_StatesEachRule(t *testing.T) {
	ns := valuesHelp(&Field{Kind: KindText, ValueRule: orkstackv1.FilterValueRule_FILTER_VALUE_RULE_NAMESPACE})
	if !strings.Contains(ns, "namespace") || !strings.Contains(ns, ".") || strings.Contains(ns, "a-z, 0-9, -") {
		t.Errorf("namespace help = %q", ns)
	}
	name := valuesHelp(&Field{Kind: KindText, ValueRule: orkstackv1.FilterValueRule_FILTER_VALUE_RULE_NAME})
	if strings.Contains(name, "a-z, 0-9, -") || !strings.Contains(name, "_") {
		t.Errorf("name help = %q", name)
	}
	if got := valuesHelp(&Field{Kind: KindText}); got != "text" {
		t.Errorf("a field with no rule is text: %q", got)
	}
}
