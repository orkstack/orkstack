package api

import (
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// TestAPI_UnknownRequestEnumValueIsRefusedInBothEncodings: an enum value a
// client sends that this server does not declare is refused INVALID_ARGUMENT
// whether it arrived as JSON (protojson DiscardUnknown turns an unknown name
// into zero) or as binary (proto3 keeps the unknown number). The ListRuns
// filter operator is such a request enum: zero is refused ("no operator") and
// any undeclared number is refused by the allowlist ("does not take ...").
func TestAPI_UnknownRequestEnumValueIsRefusedInBothEncodings(t *testing.T) {
	// JSON: an undeclared enum name becomes zero, which the server refuses.
	jsonReq := &orkstackv1.ListRunsRequest{}
	body := []byte(`{"filters":[{"field":"status","op":"A_VALUE_FROM_THE_NEXT_RELEASE","values":["RUNNING"]}]}`)
	if err := (jsonCodec{name: codecNameJSON}).Unmarshal(body, jsonReq); err != nil {
		t.Fatalf("JSON unmarshal: %v", err)
	}
	if _, err := compileFilters(jsonReq); err == nil {
		t.Fatal("JSON request with an unknown request enum value was accepted")
	} else if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("JSON refusal code = %v, want INVALID_ARGUMENT (%v)", connect.CodeOf(err), err)
	}

	// Binary: an unknown enum number survives proto.Unmarshal and is refused
	// by the same allowlist rather than taking a default branch.
	binReq := &orkstackv1.ListRunsRequest{Filters: []*orkstackv1.FieldFilter{{
		Field:  "status",
		Op:     orkstackv1.FilterOperator(99),
		Values: []string{"RUNNING"},
	}}}
	wire, err := proto.Marshal(binReq)
	if err != nil {
		t.Fatal(err)
	}
	got := &orkstackv1.ListRunsRequest{}
	if err := (protoCodec{}).Unmarshal(wire, got); err != nil {
		t.Fatalf("binary unmarshal: %v", err)
	}
	if len(got.GetFilters()) != 1 || int32(got.GetFilters()[0].GetOp()) != 99 {
		t.Fatalf("binary request did not keep the unknown enum number: %+v", got.GetFilters())
	}
	if _, err := compileFilters(got); err == nil {
		t.Fatal("binary request with an unknown request enum number was accepted")
	} else if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("binary refusal code = %v, want INVALID_ARGUMENT (%v)", connect.CodeOf(err), err)
	}
}
