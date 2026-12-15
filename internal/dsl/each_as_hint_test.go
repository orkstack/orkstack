package dsl_test

import (
	"strings"
	"testing"
)

func TestCompile_EachAsOffersTheSnakeSpelling(t *testing.T) {
	err := compileFanOut(t, `{over: "{{ .inputs.parts }}", max_items: 3, as: "my-part"}`)
	if err == nil || fieldOf(err) != "tasks[1].each.as" ||
		!strings.Contains(err.Error(), `each.as: template field name "my-part" is not a name`) ||
		!strings.Contains(err.Error(), "write it my_part") {
		t.Fatalf("error = %v (field %q), want each.as quoted with the snake spelling", err, fieldOf(err))
	}
}
