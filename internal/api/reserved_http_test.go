package api_test

import (
	"encoding/json/v2"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

type connectErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Through the real handler and JSON codec: a shipped request key a descriptor
// reserves is refused INVALID_ARGUMENT naming the field, while an unknown key
// it never knew is still ignored by DiscardUnknown.
func TestAPI_ReservedFieldIsRefusedOverHTTP(t *testing.T) {
	f := newFixture(t)
	status, body := f.postJSON(t, orkstackv1connect.RunServiceListRunsProcedure, `{"status":"RUNNING"}`)
	if status != 400 {
		t.Fatalf("status = %d, want 400\nbody: %s", status, body)
	}
	var refused connectErrorBody
	must.OKf(t, json.Unmarshal([]byte(body), &refused), "decode error body %q", body)
	if refused.Code != "invalid_argument" {
		t.Errorf("code = %q, want invalid_argument", refused.Code)
	}
	want := `the field "status" was removed from "orkstack.v1.ListRunsRequest"; this release does not accept it`
	if !strings.Contains(refused.Message, want) {
		t.Errorf("message = %q; want %q", refused.Message, want)
	}
	if strings.Contains(refused.Message, "invalid JSON") {
		t.Errorf("message = %q; reserved refusal must not be invalid JSON", refused.Message)
	}

	// Written twice: both occurrences are checked and the key is refused.
	status, body = f.postJSON(t, orkstackv1connect.RunServiceListRunsProcedure, `{"status":"RUNNING","status":"FAILED"}`)
	if status != 400 || !strings.Contains(body, "invalid_argument") {
		t.Fatalf("duplicate reserved key: status %d body %s; want 400 invalid_argument", status, body)
	}

	// A field this release never knew is still dropped by DiscardUnknown.
	status, body = f.postJSON(t, orkstackv1connect.RunServiceListRunsProcedure, `{"aFieldFromTheNextRelease":1}`)
	if status != 200 {
		t.Fatalf("unknown unreserved field: status %d body %s; want 200", status, body)
	}
	listed := &orkstackv1.ListRunsResponse{}
	must.OKf(t, json.Unmarshal([]byte(body), listed), "decode response %q", body)

	// A reserved enum value through the same codec, before any handler runs.
	status, body = f.postJSON(t, orkstackv1connect.ScheduleServiceFireScheduleProcedure,
		`{"name":"nightly","overlap":"TERMINATE_OTHER"}`)
	if status != 400 {
		t.Fatalf("reserved enum: status %d body %s; want 400", status, body)
	}
	refused = connectErrorBody{}
	must.OKf(t, json.Unmarshal([]byte(body), &refused), "decode error body %q", body)
	if refused.Code != "invalid_argument" ||
		!strings.Contains(refused.Message, `the enum value "TERMINATE_OTHER" was removed from "orkstack.v1.OverlapPolicy"`) {
		t.Errorf("reserved enum error = %+v; want invalid_argument naming TERMINATE_OTHER and OverlapPolicy", refused)
	}
}
