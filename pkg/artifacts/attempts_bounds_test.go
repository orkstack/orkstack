package artifacts

import (
	"bytes"
	"context"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/provider"
)

// atEveryBound is an honest record at each bound a read holds it to: as many
// credentials, identities and profiles as create accepts, each string as
// long as create accepts.
func atEveryBound() *orkstackv1.TaskAttempt {
	record := sampleAttempt("ork-1", "deploy", 1)
	name63 := "a" + strings.Repeat("b", provider.MaxCredentialNameBytes-1)
	for range provider.MaxCredentials {
		record.Credentials = append(record.Credentials, &orkstackv1.AttemptCredential{
			Name: name63, Grant: name63, Provider: "p" + strings.Repeat("q", provider.MaxNameBytes-1),
			Type: strings.Repeat("t", AttemptFieldMaxBytes), Issued: 3,
			Refresh: strings.Repeat("r", AttemptFieldMaxBytes), LastRefresh: strings.Repeat("l", AttemptFieldMaxBytes),
		})
	}
	for range dsl.MaxIdentitiesPerTask {
		record.Identities = append(record.Identities, &orkstackv1.AttemptIdentity{
			Name: "i" + strings.Repeat("d", dsl.MaxIdentityNameBytes-1), Audience: strings.Repeat("a", dsl.MaxAudienceBytes), TokensIssued: 2,
			FirstJti: strings.Repeat("j", AttemptFieldMaxBytes), LastJti: strings.Repeat("j", AttemptFieldMaxBytes),
			LastKid: strings.Repeat("k", AttemptFieldMaxBytes),
		})
	}
	label := strings.Repeat("v", dsl.MaxContractLabelBytes)
	for range dsl.MaxTaskDevices {
		profile := &orkstackv1.EffectiveProfile{Name: "g" + strings.Repeat("h", dsl.MaxSlug-1), Contract: label}
		for range AttemptRunContractsMax {
			profile.RunContracts = append(profile.RunContracts, label)
		}
		for i := range dsl.MaxTaskGPU {
			profile.UnitIndices = append(profile.UnitIndices, int32(i))
		}
		record.Profiles = append(record.Profiles, profile)
	}
	return record
}

// TestCheckAttemptBounds_AnHonestRecordAtEveryBoundPasses: each bound is what
// create accepts, so no honest record is marked over one. All of them at once
// are more than AttemptMaxBytes, which a write already refuses (PutAttempt):
// the bounds below are each field's, the byte limit the whole record's.
func TestCheckAttemptBounds_AnHonestRecordAtEveryBoundPasses(t *testing.T) {
	record := atEveryBound()
	if why := CheckAttemptBounds(record); why != "" {
		t.Fatalf("an honest record at every bound is over one: %s", why)
	}
}

// TestCheckAttemptBounds_ASparseHonestRecordPasses: what an honest Orker
// writes may leave strings empty (a credential never issued names no
// provider and no type), and a name may no longer match today's grammar.
func TestCheckAttemptBounds_ASparseHonestRecordPasses(t *testing.T) {
	record := sampleAttempt("ork-1", "deploy", 1)
	record.Credentials = []*orkstackv1.AttemptCredential{{Name: "db", Grant: "vault-app"}, {}}
	record.Identities = []*orkstackv1.AttemptIdentity{{Name: "ci"}, {}}
	record.Profiles = []*orkstackv1.EffectiveProfile{{Name: "gpu"}, {Name: "Renamed_Profile", RunContracts: []string{""}}}
	if why := CheckAttemptBounds(record); why != "" {
		t.Fatalf("a sparse honest record is over a bound: %s", why)
	}
}

func TestCheckAttemptBounds_EachBoundOneOver(t *testing.T) {
	over := map[string]func(*orkstackv1.TaskAttempt){
		"a credential too many": func(r *orkstackv1.TaskAttempt) {
			r.Credentials = append(r.Credentials, r.Credentials[0])
		},
		"a credential's name":     func(r *orkstackv1.TaskAttempt) { r.Credentials[0].Name += "x" },
		"a credential's grant":    func(r *orkstackv1.TaskAttempt) { r.Credentials[1].Grant += "x" },
		"a credential's provider": func(r *orkstackv1.TaskAttempt) { r.Credentials[2].Provider += "x" },
		"a credential's type":     func(r *orkstackv1.TaskAttempt) { r.Credentials[3].Type += "x" },
		"a credential's refresh":  func(r *orkstackv1.TaskAttempt) { r.Credentials[4].Refresh += "x" },
		"a credential's last refresh": func(r *orkstackv1.TaskAttempt) {
			r.Credentials[5].LastRefresh += "x"
		},
		"an identity too many": func(r *orkstackv1.TaskAttempt) {
			r.Identities = append(r.Identities, r.Identities[0])
		},
		"an identity's name":      func(r *orkstackv1.TaskAttempt) { r.Identities[0].Name += "x" },
		"an identity's audience":  func(r *orkstackv1.TaskAttempt) { r.Identities[1].Audience += "x" },
		"an identity's first jti": func(r *orkstackv1.TaskAttempt) { r.Identities[2].FirstJti += "x" },
		"an identity's last jti":  func(r *orkstackv1.TaskAttempt) { r.Identities[3].LastJti += "x" },
		"an identity's kid":       func(r *orkstackv1.TaskAttempt) { r.Identities[4].LastKid += "x" },
		"a profile too many": func(r *orkstackv1.TaskAttempt) {
			r.Profiles = append(r.Profiles, r.Profiles[0])
		},
		"a profile's name":     func(r *orkstackv1.TaskAttempt) { r.Profiles[0].Name += "x" },
		"a profile's contract": func(r *orkstackv1.TaskAttempt) { r.Profiles[1].Contract += "x" },
		"a run contract too many": func(r *orkstackv1.TaskAttempt) {
			r.Profiles[2].RunContracts = append(r.Profiles[2].RunContracts, "1")
		},
		"a run contract's label": func(r *orkstackv1.TaskAttempt) { r.Profiles[3].RunContracts[0] += "x" },
		"a unit too many": func(r *orkstackv1.TaskAttempt) {
			r.Profiles[4].UnitIndices = append(r.Profiles[4].UnitIndices, 0)
		},
	}
	for name, change := range over {
		t.Run(name, func(t *testing.T) {
			record := atEveryBound()
			change(record)
			if why := CheckAttemptBounds(record); why == "" {
				t.Fatal("a record one over the bound passes")
			}
		})
	}
}

func TestReadAttemptDocument(t *testing.T) {
	ref := AttemptRef{RunID: "ork-1", TaskID: "deploy", Item: ItemOf(new(int32(3))), Attempt: 2}
	honest := sampleAttempt("ork-1", "deploy", 2)
	honest.Item = new(int32(3))
	document, err := MarshalAttempt(honest)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("an honest record is read as it was written", func(t *testing.T) {
		got := readAttemptDocument(ref, "k", document, false)
		if got.Problem != "" || !bytes.Equal(got.Raw, document) || got.Record.GetError().GetCode() != "CONTAINER_EXIT_NONZERO" {
			t.Fatalf("%+v", got)
		}
	})
	tooMany := atEveryBound()
	tooMany.Credentials = append(tooMany.Credentials, tooMany.Credentials[0])
	tooMany.Attempt, tooMany.Item = 2, new(int32(3))
	overList, err := MarshalAttempt(tooMany)
	if err != nil {
		t.Fatal(err)
	}
	posing := sampleAttempt("ork-1", "deploy", 2)
	posing.Item = new(int32(3))
	posing.Outcome = orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_UNSPECIFIED
	posing.Error = &orkstackv1.Error{Code: ReasonAttemptRecordOverBound, Message: "planted"}
	poser, err := MarshalAttempt(posing)
	if err != nil {
		t.Fatal(err)
	}
	elsewhere := sampleAttempt("ork-1", "deploy", 5)
	elsewhere.Item = new(int32(3))
	misfiled, err := MarshalAttempt(elsewhere)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		raw     []byte
		oversum bool
		code    string
	}{
		"a record that names another attempt":  {raw: misfiled, code: ReasonAttemptRecordUnreadable},
		"a record that poses as a placeholder": {raw: poser, code: ReasonAttemptRecordUnreadable},
		"a record over the bytes a read takes": {raw: document, oversum: true, code: ReasonAttemptRecordOverBound},
		"a record over a list's bound":         {raw: overList, code: ReasonAttemptRecordOverBound},
		"a record that does not decode":        {raw: []byte(`{"runId": "ork-1", "outcome": 7, `), code: ReasonAttemptRecordUnreadable},
		"a record that is not JSON at all":     {raw: []byte("\x00\xff"), code: ReasonAttemptRecordUnreadable},
	} {
		t.Run(name, func(t *testing.T) {
			got := readAttemptDocument(ref, "k", tc.raw, tc.oversum)
			if got.Problem != tc.code || got.Raw != nil {
				t.Fatalf("problem %q, raw %d bytes; want %q and no bytes", got.Problem, len(got.Raw), tc.code)
			}
			r := got.Record
			if r.GetRunId() != "ork-1" || r.GetTaskId() != "deploy" || r.GetAttempt() != 2 || r.GetItem() != 3 ||
				r.GetError().GetCode() != tc.code || r.GetError().GetMessage() == "" {
				t.Fatalf("placeholder = %v", r)
			}
			if r.GetOutcome() != orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_UNSPECIFIED || len(r.GetCredentials())+len(r.GetIdentities())+len(r.GetProfiles()) != 0 {
				t.Fatalf("the placeholder carries what the record said: %v", r)
			}
			if strings.Contains(r.GetError().GetMessage(), "ork-1") && tc.code == ReasonAttemptRecordUnreadable {
				t.Fatalf("the placeholder's message quotes the record: %q", r.GetError().GetMessage())
			}
		})
	}
}

// TestAttemptStores_ABadRecordStandsInItsPlace: one record over its bounds
// and one that does not decode are each read as a placeholder in their place,
// and the task's other records are still read, from every store and by both
// read paths.
func TestAttemptStores_ABadRecordStandsInItsPlace(t *testing.T) {
	local, err := NewLocalAttemptStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = local.Close() })
	memory := NewMemoryAttemptStore()
	big := bytes.Repeat([]byte(" "), AttemptMaxBytes)
	planted := map[int32][]byte{
		2: []byte("{not json"),
		3: append(append([]byte{}, big...), []byte(`{"runId":"ork-1"}`)...),
	}
	plant := map[string]func(t *testing.T, key string, raw []byte){
		"local": func(t *testing.T, key string, raw []byte) {
			if _, err := local.b.put(context.Background(), key, "application/json", raw); err != nil {
				t.Fatal(err)
			}
		},
		"memory": func(t *testing.T, key string, raw []byte) {
			ref, ok := ParseAttemptKey(key)
			if !ok {
				t.Fatalf("key %q", key)
			}
			if err := memory.PlantAttemptDocument(ref, raw); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, store := range map[string]interface {
		AttemptStore
		AttemptDocumentReader
		RunAttemptReader
	}{"local": local, "memory": memory} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			for _, n := range []int32{1, 4} {
				if err := store.PutAttempt(ctx, sampleAttempt("ork-1", "deploy", n)); err != nil {
					t.Fatal(err)
				}
			}
			for n, raw := range planted {
				key, err := AttemptKey(AttemptRef{RunID: "ork-1", TaskID: "deploy", Item: NoItem, Attempt: n})
				if err != nil {
					t.Fatal(err)
				}
				plant[name](t, key, raw)
			}
			records, err := store.ListAttempts(ctx, "ork-1", "deploy", NoItem)
			if err != nil {
				t.Fatalf("one bad record fails the listing: %v", err)
			}
			want := []string{"CONTAINER_EXIT_NONZERO", ReasonAttemptRecordUnreadable, ReasonAttemptRecordOverBound, "CONTAINER_EXIT_NONZERO"}
			if len(records) != len(want) {
				t.Fatalf("%d records, want %d", len(records), len(want))
			}
			for i, r := range records {
				if r.GetAttempt() != int32(i+1) || r.GetError().GetCode() != want[i] {
					t.Errorf("record %d: attempt %d, code %q; want %d, %q", i, r.GetAttempt(), r.GetError().GetCode(), i+1, want[i])
				}
			}
			documents, err := store.ReadAttemptDocuments(ctx, "ork-1", "deploy", NoItem)
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range documents {
				if (d.Problem != "") != (d.Ref.Attempt == 2 || d.Ref.Attempt == 3) || (d.Problem != "" && d.Raw != nil) {
					t.Errorf("attempt %d: problem %q, %d raw bytes", d.Ref.Attempt, d.Problem, len(d.Raw))
				}
			}
			got, err := store.GetAttempt(ctx, AttemptRef{RunID: "ork-1", TaskID: "deploy", Item: NoItem, Attempt: 3})
			if err != nil || got.GetError().GetCode() != ReasonAttemptRecordOverBound {
				t.Fatalf("GetAttempt of the record over its bound: %v, %v", got, err)
			}
		})
	}
}

// FuzzReadAttemptDocument holds the read of a stored record, which an Orker's
// storage credential can write, to what it claims: it never panics, it
// answers the record's own coordinates whatever the bytes say, and it either
// serves the bytes and a record within its bounds, or a placeholder and no
// bytes.
func FuzzReadAttemptDocument(f *testing.F) {
	honest, _ := MarshalAttempt(sampleAttempt("ork-1", "deploy", 2))
	item := sampleAttempt("ork-1", "deploy", 2)
	item.Item = new(int32(4))
	ofItem, _ := MarshalAttempt(item)
	bounded := atEveryBound()
	bounded.Attempt = 2
	atBounds, _ := MarshalAttempt(bounded)
	for _, seed := range []struct {
		raw  []byte
		item int32
	}{
		{honest, -1}, {ofItem, 4}, {ofItem, -1}, {atBounds, -1},
		{[]byte("{not json"), -1},
		{[]byte(`{"runId":"ork-other","taskId":"x","attempt":9}`), -1},
		{[]byte(`{"runId":"ork-1","taskId":"deploy","attempt":2,"credentials":[{"name":"a","grant":"g"}]}`), -1},
		{[]byte(`{"runId":"ork-1","taskId":"deploy","attempt":2,"credentials":[{},{},{},{},{},{},{},{},{}]}`), -1},
		{[]byte(`{"runId":"ork-1","taskId":"deploy","attempt":2,"identities":[{"audience":"` + strings.Repeat("a", 300) + `"}]}`), -1},
		{[]byte(`{"runId":"ork-1","taskId":"deploy","attempt":2,"outcome":"ATTEMPT_OUTCOME_UNSPECIFIED","error":{"code":"ATTEMPT_RECORD_UNREADABLE"}}`), -1},
	} {
		f.Add(seed.raw, seed.item)
	}
	f.Fuzz(func(t *testing.T, raw []byte, index int32) {
		ref := AttemptRef{RunID: "ork-1", TaskID: "deploy", Item: NoItem, Attempt: 2}
		if index >= 0 {
			ref.Item = ItemOf(&index)
		}
		got := readAttemptDocument(ref, "k", raw, len(raw) > AttemptMaxBytes)
		if got.Ref != ref || got.Key != "k" || got.Record == nil {
			t.Fatalf("%+v", got)
		}
		r := got.Record
		switch got.Problem {
		case "":
			if !bytes.Equal(got.Raw, raw) || CheckAttemptBounds(r) != "" || AttemptRecordProblem(r) != "" {
				t.Fatalf("served a record over its bounds: %v", r)
			}
			if r.GetRunId() != ref.RunID || r.GetTaskId() != ref.TaskID || r.GetAttempt() != ref.Attempt || ItemOf(r.Item) != ref.Item {
				t.Fatalf("served a record of another attempt: %v for %+v", r, ref)
			}
		case ReasonAttemptRecordOverBound, ReasonAttemptRecordUnreadable:
			if got.Raw != nil || r.GetRunId() != ref.RunID || r.GetTaskId() != ref.TaskID || r.GetAttempt() != ref.Attempt || ItemOf(r.Item) != ref.Item {
				t.Fatalf("placeholder %v with %d bytes for %+v", r, len(got.Raw), ref)
			}
			if r.GetError().GetCode() != got.Problem || AttemptRecordProblem(r) != got.Problem || r.GetError().GetMessage() == "" {
				t.Fatalf("placeholder %v does not read as one", r)
			}
		default:
			t.Fatalf("problem %q", got.Problem)
		}
	})
}

func TestLimitAttemptRefs_KeepsTheFirstOfEachScopeAndNamesTheFirstCut(t *testing.T) {
	var refs []AttemptRef
	for n := int32(1); n <= AttemptRecordsPerScopeMax+2; n++ {
		refs = append(refs, AttemptRef{RunID: "ork-1", TaskID: "a", Item: NoItem, Attempt: n})
	}
	refs = append(refs, AttemptRef{RunID: "ork-1", TaskID: "b", Item: NoItem, Attempt: 1})
	kept, cut := LimitAttemptRefs(refs)
	if len(kept) != AttemptRecordsPerScopeMax+1 || len(cut) != 1 || cut[0].TaskID != "a" || cut[0].Attempt != AttemptRecordsPerScopeMax+1 {
		t.Fatalf("kept %d, cut %+v", len(kept), cut)
	}
}

func TestAttemptFillMax_IsTheRunsAttemptPlusTheMargin(t *testing.T) {
	for engine, want := range map[int32]int32{0: AttemptFillMargin, 3: 3 + AttemptFillMargin, -5: AttemptFillMargin} {
		if got := AttemptFillMax(engine); got != want {
			t.Errorf("AttemptFillMax(%d) = %d, want %d", engine, got, want)
		}
	}
}

// TestAttemptStores_ReadAtMostTheLimitOfOneScope: one record past the limit
// stands as a placeholder for the rest, which are neither read nor served.
func TestAttemptStores_ReadAtMostTheLimitOfOneScope(t *testing.T) {
	local, err := NewLocalAttemptStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = local.Close() })
	for name, store := range map[string]interface {
		AttemptStore
		AttemptDocumentReader
	}{"local": local, "memory": NewMemoryAttemptStore()} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			for n := int32(1); n <= AttemptRecordsPerScopeMax+3; n++ {
				if err := store.PutAttempt(ctx, sampleAttempt("ork-1", "deploy", n)); err != nil {
					t.Fatal(err)
				}
			}
			documents, err := store.ReadAttemptDocuments(ctx, "ork-1", "deploy", NoItem)
			if err != nil {
				t.Fatal(err)
			}
			if len(documents) != AttemptRecordsPerScopeMax+1 {
				t.Fatalf("%d documents, want %d and one placeholder", len(documents), AttemptRecordsPerScopeMax)
			}
			over := documents[AttemptRecordsPerScopeMax]
			if over.Problem != ReasonAttemptRecordsOverLimit || over.Ref.Attempt != AttemptRecordsPerScopeMax+1 || over.Raw != nil ||
				AttemptRecordProblem(over.Record) != ReasonAttemptRecordsOverLimit {
				t.Fatalf("the last document is %+v", over)
			}
		})
	}
}

func TestWarnedKeys_OncePerKeyAndBounded(t *testing.T) {
	w := &warnedKeys{seen: map[string]bool{}}
	if !w.first("a") || w.first("a") {
		t.Fatal("a key is not warned exactly once")
	}
	for i := range warnedAttemptsMax {
		w.first(strings.Repeat("k", i+1))
	}
	if len(w.seen) != warnedAttemptsMax || len(w.order) != warnedAttemptsMax || !w.first("a") {
		t.Fatalf("remembers %d keys; the oldest was not forgotten", len(w.seen))
	}
}

// TestRunAttemptRefs_AgreeWithListAttemptsPastTheLimit: the run-wide listing
// names, of a scope with more records than a read takes, exactly what a
// per-task listing answers: the first AttemptRecordsPerScopeMax, then the
// one past them that its placeholder stands at, and none after.
func TestRunAttemptRefs_AgreeWithListAttemptsPastTheLimit(t *testing.T) {
	local, err := NewLocalAttemptStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = local.Close() })
	for name, store := range map[string]interface {
		AttemptStore
		RunAttemptReader
	}{"local": local, "memory": NewMemoryAttemptStore()} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			counts := map[string]int32{"alpha": AttemptRecordsPerScopeMax + 5, "beta": 1}
			for task, n := range counts {
				for attempt := int32(1); attempt <= n; attempt++ {
					if err := store.PutAttempt(ctx, sampleAttempt("ork-1", task, attempt)); err != nil {
						t.Fatal(err)
					}
				}
			}
			refs, err := store.ListRunAttemptRefs(ctx, "ork-1")
			if err != nil {
				t.Fatal(err)
			}
			var want []AttemptRef
			for _, task := range []string{"alpha", "beta"} {
				records, err := store.ListAttempts(ctx, "ork-1", task, NoItem)
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range records {
					want = append(want, AttemptRef{RunID: "ork-1", TaskID: task, Item: NoItem, Attempt: r.GetAttempt()})
				}
			}
			if len(refs) != AttemptRecordsPerScopeMax+2 || len(refs) != len(want) {
				t.Fatalf("run-wide listing %d refs, per-task listings %d; want %d each", len(refs), len(want), AttemptRecordsPerScopeMax+2)
			}
			for i := range want {
				if refs[i] != want[i] {
					t.Fatalf("ref %d = %v, want %v", i, refs[i], want[i])
				}
			}
		})
	}
}
