package task

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	enumspb "go.temporal.io/api/enums/v1"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The payload key attribute is required, not warned about, where payload
// encryption is on: a sealed run's key id must be countable before a key file
// is retired (temporal-tls.md §2.4).

// Unmanaged, encryption on, attribute missing: the boot is refused, naming
// the attribute, its type and the command that creates it.
func TestCheckSearchAttributes_PayloadEngineKeyRequiredWhenEncrypting(t *testing.T) {
	attrs := allRunAttributes()
	svc := &fakeOperator{custom: attrs}
	var logs bytes.Buffer

	_, err := checkSearchAttributesWith(context.Background(), svc, "ork-main", slog.New(slog.NewTextHandler(&logs, nil)), IndexOptions{PayloadEncryption: true})
	if !errors.Is(err, ErrRequiredSearchAttribute) {
		t.Fatalf("err = %v, want ErrRequiredSearchAttribute", err)
	}
	for _, part := range []string{SearchAttrOrkflowPayloadEngineKey, "Keyword", "temporal operator search-attribute create --namespace ork-main --name " + SearchAttrOrkflowPayloadEngineKey + " --type Keyword"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("error %q does not name %q", err, part)
		}
	}
}

// Present, or encryption off, the boot goes on; off, a missing one is not
// even read for.
func TestCheckSearchAttributes_PayloadEngineKeyPresentOrNotNeeded(t *testing.T) {
	attrs := allRunAttributes()
	attrs[SearchAttrOrkflowPayloadEngineKey] = enumspb.INDEXED_VALUE_TYPE_KEYWORD
	answers, err := checkSearchAttributesWith(context.Background(), &fakeOperator{custom: attrs}, "ork-main", slog.New(slog.DiscardHandler), IndexOptions{PayloadEncryption: true})
	must.OKf(t, err, "present")
	if !answers.PayloadEngineKey {
		t.Fatal("present, but the answer says the payload key attribute is not")
	}

	var logs bytes.Buffer
	_, err = checkSearchAttributesWith(context.Background(), &fakeOperator{custom: allRunAttributes()}, "ork-main", slog.New(slog.NewTextHandler(&logs, nil)), IndexOptions{})
	must.OKf(t, err, "off")
	if strings.Contains(logs.String(), SearchAttrOrkflowPayloadEngineKey) {
		t.Fatalf("encryption off, but the log names the payload key attribute: %q", logs.String())
	}
}

// A list that fails is not a pass for a required attribute.
func TestCheckSearchAttributes_PayloadEngineKeyListFailureRefuses(t *testing.T) {
	svc := &fakeOperator{listEr: errors.New("down")}
	_, err := checkSearchAttributesWith(context.Background(), svc, "ork-main", slog.New(slog.DiscardHandler), IndexOptions{PayloadEncryption: true})
	if !errors.Is(err, ErrRequiredSearchAttribute) {
		t.Fatalf("err = %v, want ErrRequiredSearchAttribute", err)
	}
}

// Managed, encryption on: the attribute is registered with the others; a
// cluster that refuses it refuses the boot.
func TestEnsurePayloadEngineKeySearchAttribute(t *testing.T) {
	svc := &fakeOperator{}
	must.OKf(t, ensurePayloadEngineKeySearchAttribute(context.Background(), svc, "ork-main"), "ensure")
	if svc.custom[SearchAttrOrkflowPayloadEngineKey] != enumspb.INDEXED_VALUE_TYPE_KEYWORD {
		t.Fatalf("registered %v, want the payload key attribute as Keyword", svc.custom)
	}

	refusing := &fakeOperator{addErr: errors.New("permission denied")}
	err := ensurePayloadEngineKeySearchAttribute(context.Background(), refusing, "ork-main")
	if !errors.Is(err, ErrRequiredSearchAttribute) || !strings.Contains(err.Error(), SearchAttrOrkflowPayloadEngineKey) {
		t.Fatalf("err = %v, want ErrRequiredSearchAttribute naming the attribute", err)
	}
}

// Whether the cluster has the payload key attribute is asked of the cluster,
// whatever this engine's own setting: an engine with payload encryption off
// still has to say whether a run of another can carry it. A cluster that
// cannot be asked is an error, never an absent attribute, and an attribute of
// another type is an error too: a query on it would fail, and a run could
// carry it.
func TestPayloadEngineKeyPresent(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		svc     *fakeOperator
		want    bool
		wantErr bool
	}{
		{name: "present", svc: &fakeOperator{custom: map[string]enumspb.IndexedValueType{
			SearchAttrOrkflowPayloadEngineKey: enumspb.INDEXED_VALUE_TYPE_KEYWORD}}, want: true},
		{name: "absent", svc: &fakeOperator{custom: map[string]enumspb.IndexedValueType{}}},
		{name: "of another type", svc: &fakeOperator{custom: map[string]enumspb.IndexedValueType{
			SearchAttrOrkflowPayloadEngineKey: enumspb.INDEXED_VALUE_TYPE_TEXT}}, wantErr: true},
		{name: "not readable", svc: &fakeOperator{listEr: errors.New("away")}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := payloadEngineKeyPresent(ctx, tc.svc, "ns")
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("payloadEngineKeyPresent = %t, %v; want %t, error %t", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
