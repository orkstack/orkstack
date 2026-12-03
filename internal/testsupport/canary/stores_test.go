package canary

import (
	"slices"
	"testing"
)

func TestInText(t *testing.T) {
	got := InText("the engine's log", "a line\nholding s3cr3t and ***\n", "s3cr3t", "absent", "")
	if !slices.Equal(got, []string{`the engine's log holds "s3cr3t"`}) {
		t.Fatalf("InText = %v", got)
	}
}
