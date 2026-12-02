package task

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// With temporal.manage_namespace false, a binary describes the namespace and
// registers nothing: the cluster's own control plane administers it.
func TestCheckNamespace_DescribesAndRegistersNothing(t *testing.T) {
	svc := &fakeNamespaceService{}

	must.OKf(t, checkNamespace(context.Background(), svc, "ork-main"), "checkNamespace")
	if len(svc.described) != 1 || svc.described[0] != "ork-main" {
		t.Fatalf("described = %v, want [ork-main]", svc.described)
	}
	if len(svc.registeredNames) != 0 {
		t.Fatalf("registered = %v, want none", svc.registeredNames)
	}
}

// A namespace the cluster does not have refuses the boot, naming the namespace,
// the setting, and the cluster command that creates it.
func TestCheckNamespace_RefusesAMissingNamespace(t *testing.T) {
	svc := &fakeNamespaceService{describeErr: serviceerror.NewNamespaceNotFound("ork-main")}

	err := checkNamespace(context.Background(), svc, "ork-main")
	if !errors.Is(err, ErrNamespaceMissing) {
		t.Fatalf("err = %v, want ErrNamespaceMissing", err)
	}
	for _, want := range []string{`"ork-main"`, "temporal.manage_namespace", "temporal operator namespace create --namespace ork-main"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
	if len(svc.registeredNames) != 0 {
		t.Fatalf("registered = %v, want none", svc.registeredNames)
	}
}

// A describe the cluster could not answer is not a pass.
func TestCheckNamespace_ADescribeThatFailsRefuses(t *testing.T) {
	svc := &fakeNamespaceService{describeErr: serviceerror.NewUnavailable("down")}

	err := checkNamespace(context.Background(), svc, "ork-main")
	if err == nil || errors.Is(err, ErrNamespaceMissing) {
		t.Fatalf("err = %v, want a describe failure that is not ErrNamespaceMissing", err)
	}
}

// The default namespace always exists and is not asked about.
func TestCheckNamespace_DefaultNamespaceIsNotAsked(t *testing.T) {
	svc := &fakeNamespaceService{describeErr: serviceerror.NewUnavailable("down")}

	must.OKf(t, checkNamespace(context.Background(), svc, ""), "checkNamespace")
	if len(svc.described) != 0 {
		t.Fatalf("described = %v, want none", svc.described)
	}
}

// With every attribute present and of its type, the read answers every index
// usable and adds nothing.
func TestCheckSearchAttributes_AllPresent(t *testing.T) {
	svc := &fakeOperator{custom: allRunAttributes()}
	var logs bytes.Buffer

	answers, err := checkSearchAttributes(context.Background(), svc, "ork-main", slog.New(slog.NewTextHandler(&logs, nil)))
	must.OKf(t, err, "checkSearchAttributes")
	want := IndexAnswers{Namespace: true, Origin: true, Root: true, Paused: true, Concurrency: true, ResultsRecorded: true}
	if answers != want {
		t.Fatalf("answers = %+v, want %+v", answers, want)
	}
	if len(svc.added) != 0 {
		t.Fatalf("added = %v, want none", svc.added)
	}
	if logs.Len() != 0 {
		t.Fatalf("logged %q, want nothing", logs.String())
	}
}

// A missing attribute is warned about by name and type, with the command
// that creates it, and only the index it serves is unusable. Nothing is
// registered.
func TestCheckSearchAttributes_WarnsOfEachMissingOne(t *testing.T) {
	attrs := allRunAttributes()
	delete(attrs, SearchAttrOrkflowOriginRootRunId)
	delete(attrs, SearchAttrOrkflowConcurrencyHeld)
	svc := &fakeOperator{custom: attrs}
	var logs bytes.Buffer

	answers, err := checkSearchAttributes(context.Background(), svc, "ork-main", slog.New(slog.NewTextHandler(&logs, nil)))
	must.OKf(t, err, "checkSearchAttributes")
	want := IndexAnswers{Namespace: true, Origin: true, Root: false, Paused: true, Concurrency: false, ResultsRecorded: true}
	if answers != want {
		t.Fatalf("answers = %+v, want %+v", answers, want)
	}
	if len(svc.added) != 0 {
		t.Fatalf("added = %v, want none", svc.added)
	}
	for _, line := range []string{
		"search_attribute=" + SearchAttrOrkflowOriginRootRunId,
		"type=Keyword",
		"temporal operator search-attribute create --namespace ork-main --name " + SearchAttrOrkflowOriginRootRunId + " --type Keyword",
		"search_attribute=" + SearchAttrOrkflowConcurrencyHeld,
		"type=KeywordList",
	} {
		if !strings.Contains(logs.String(), line) {
			t.Errorf("log %q does not hold %q", logs.String(), line)
		}
	}
}

// An attribute of another type is as unusable as a missing one, and said so.
func TestCheckSearchAttributes_AWrongTypeIsUnusable(t *testing.T) {
	attrs := allRunAttributes()
	attrs[SearchAttrOrkflowRunQueued] = enumspb.INDEXED_VALUE_TYPE_TEXT
	svc := &fakeOperator{custom: attrs}
	var logs bytes.Buffer

	answers, err := checkSearchAttributes(context.Background(), svc, "ork-main", slog.New(slog.NewTextHandler(&logs, nil)))
	must.OKf(t, err, "checkSearchAttributes")
	if answers.Concurrency {
		t.Fatalf("concurrency usable with %s of type Text", SearchAttrOrkflowRunQueued)
	}
	if !strings.Contains(logs.String(), "found=Text") {
		t.Errorf("log %q does not name the type found", logs.String())
	}
}

// A list the cluster could not answer leaves every index unusable and is
// warned about; it is not a reason to refuse the boot, as a refused
// registration is not today.
func TestCheckSearchAttributes_AListThatFailsIsUnusable(t *testing.T) {
	svc := &fakeOperator{listEr: serviceerror.NewPermissionDenied("no", "")}
	var logs bytes.Buffer

	answers, err := checkSearchAttributes(context.Background(), svc, "ork-main", slog.New(slog.NewTextHandler(&logs, nil)))
	must.OKf(t, err, "checkSearchAttributes")
	if answers != (IndexAnswers{}) {
		t.Fatalf("answers = %+v, want none usable", answers)
	}
	if !strings.Contains(logs.String(), "level=WARN") {
		t.Errorf("log %q holds no warning", logs.String())
	}
}

func allRunAttributes() map[string]enumspb.IndexedValueType {
	attrs := map[string]enumspb.IndexedValueType{}
	for _, group := range runIndexGroups {
		for name, kind := range group.attrs {
			attrs[name] = kind
		}
	}
	return attrs
}

// The check reads exactly the attributes the managed boot registers, so a
// release that adds one to EnsureSearchAttributes adds it to the check.
func TestCheckSearchAttributes_ReadsWhatTheManagedBootRegisters(t *testing.T) {
	svc := &fakeOperator{}
	ctx := context.Background()
	for _, ensure := range []func(context.Context, searchAttributeRegistrar, string) (bool, error){
		ensureRunSearchAttributes, ensureRunOriginSearchAttributes, ensureRunRootSearchAttribute,
		ensureRunPausedSearchAttribute, ensureRunResultsRecordedSearchAttribute, ensureConcurrencySearchAttributes,
	} {
		_, err := ensure(ctx, svc, "ork-main")
		must.OKf(t, err, "ensure")
	}
	checked := allRunAttributes()
	if len(svc.custom) != len(checked) {
		t.Fatalf("registered %d attributes, checked %d", len(svc.custom), len(checked))
	}
	for name, kind := range svc.custom {
		if checked[name] != kind {
			t.Errorf("%s registered as %v, checked as %v", name, kind, checked[name])
		}
	}
}

func TestManageNamespaceFromEnv(t *testing.T) {
	for _, tc := range []struct {
		raw     string
		want    bool
		wantErr bool
	}{
		{raw: "", want: true},
		{raw: "true", want: true},
		{raw: "false", want: false},
		{raw: "0", want: false},
		{raw: "no", wantErr: true},
	} {
		got, err := ManageNamespaceFromEnv(func(k string) string {
			if k == ManageNamespaceVar {
				return tc.raw
			}
			return ""
		})
		if tc.wantErr {
			if err == nil || !strings.Contains(err.Error(), ManageNamespaceVar) {
				t.Errorf("%q: err = %v, want one naming %s", tc.raw, err, ManageNamespaceVar)
			}
			continue
		}
		must.OKf(t, err, "%q", tc.raw)
		if got != tc.want {
			t.Errorf("%q: got %v, want %v", tc.raw, got, tc.want)
		}
	}
}
