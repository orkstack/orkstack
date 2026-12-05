package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// adminService is a Service over a data keys world, with two keys of the
// engines and a count of runs per key.
func adminService(t *testing.T, w *dataKeysWorld, runs func(context.Context, string) (int64, bool, error)) *Service {
	t.Helper()
	var keys []*payloadcrypt.Key
	for i := byte(1); i <= 2; i++ {
		k, err := payloadcrypt.NewKey(append(make([]byte, payloadcrypt.KeySize-1), i))
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	engineKeys, err := payloadcrypt.NewEngineKeys(keys...)
	if err != nil {
		t.Fatal(err)
	}
	return &Service{payloadDataKeys: w.keys, payloadEngineKeys: engineKeys, payloadKeyRuns: runs}
}

func req[T any](m *T) *connect.Request[T] { return connect.NewRequest(m) }

// ListPayloadKeys lists a namespace's stored data keys, oldest first, never a
// key's bytes, marks the one the namespace selects now, says when it was
// rotated, and counts each key of the engines' runs.
func TestListPayloadKeys(t *testing.T) {
	ctx := context.Background()
	w, id, _ := rewrapWorld(t)
	w.keys.Rotate = time.Nanosecond
	w.now = w.now.Add(time.Hour)
	w.policy.Key = oldKeyName
	second, _, err := w.keys.DataKey(ctx, "payments")
	if err != nil {
		t.Fatal(err)
	}
	w.policy.Key = newKeyName
	stamp := w.now.Add(time.Minute)
	w.store.stamp = stamp
	if _, err := w.keys.Rewrap(ctx, "payments"); err != nil {
		t.Fatal(err)
	}
	// One more, still under the old key.
	w.policy.Key = oldKeyName
	w.now = w.now.Add(time.Hour)
	third, _, err := w.keys.DataKey(ctx, "payments")
	if err != nil {
		t.Fatal(err)
	}
	w.policy.Key = newKeyName

	asked := map[string]int{}
	s := adminService(t, w, func(_ context.Context, key string) (int64, bool, error) {
		asked[key]++
		return int64(len(key)), true, nil
	})
	resp, err := s.ListPayloadKeys(ctx, req(&orkstackv1.ListPayloadKeysRequest{Namespace: "payments"}))
	if err != nil {
		t.Fatal(err)
	}
	got := resp.Msg
	if len(got.GetKeys()) != 3 || got.GetKeys()[0].GetId() != id || got.GetKeys()[1].GetId() != second || got.GetKeys()[2].GetId() != third {
		t.Fatalf("keys = %v", got.GetKeys())
	}
	for i, wantCurrent := range []bool{true, true, false} {
		k := got.GetKeys()[i]
		if k.GetCurrent() != wantCurrent || k.GetProvider() != "kms" || k.GetBy() != "engine-1" || k.GetCreatedAt() == nil {
			t.Errorf("key %d = %v, want current %t", i, k, wantCurrent)
		}
		if (k.GetRewrappedAt() != nil) != wantCurrent {
			t.Errorf("key %d rewrapped_at = %v", i, k.GetRewrappedAt())
		}
	}
	if got.GetKeys()[0].GetKey() != newKeyName || got.GetKeys()[2].GetKey() != oldKeyName {
		t.Errorf("keys name %q and %q", got.GetKeys()[0].GetKey(), got.GetKeys()[2].GetKey())
	}
	if !got.GetRotateAfter().AsTime().Equal(stamp) {
		t.Errorf("rotate_after = %v, want %v", got.GetRotateAfter().AsTime(), stamp)
	}
	if len(got.GetEngineKeys()) != 2 {
		t.Fatalf("engine_keys = %v", got.GetEngineKeys())
	}
	for _, c := range got.GetEngineKeys() {
		if c.GetRuns() != int64(len(c.GetEngineKeyId())) || c.GetRunsUnavailableReason() != "" || asked[c.GetEngineKeyId()] != 1 {
			t.Errorf("engine key count = %v", c)
		}
		if c.GetSchedules() != 0 || c.GetSchedulesUnavailableReason() != "no schedule holds a key yet" {
			t.Errorf("schedules = %d, %q", c.GetSchedules(), c.GetSchedulesUnavailableReason())
		}
	}
	// No key material in the answer: PayloadKeyInfo has no bytes field.
	if strings.Contains(resp.Msg.String(), "wrapped-") {
		t.Errorf("the answer holds wrapped bytes: %v", resp.Msg)
	}
}

// A cluster that does not index runs by key, or cannot be asked, says so for
// each key and never answers a zero.
func TestListPayloadKeys_RunsThatCannotBeCounted(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		runs   func(context.Context, string) (int64, bool, error)
		reason string
	}{
		"not indexed": {func(context.Context, string) (int64, bool, error) { return 0, false, nil },
			"the cluster does not index runs by their payload key"},
		"not answering": {func(context.Context, string) (int64, bool, error) { return 0, true, errors.New("cluster away") },
			"the cluster could not be asked"},
		"no reader": {nil, "this engine cannot count runs"},
	} {
		t.Run(name, func(t *testing.T) {
			w, _, _ := rewrapWorld(t)
			s := adminService(t, w, tc.runs)
			resp, err := s.ListPayloadKeys(ctx, req(&orkstackv1.ListPayloadKeysRequest{Namespace: "payments"}))
			if err != nil || len(resp.Msg.GetEngineKeys()) != 2 {
				t.Fatalf("ListPayloadKeys = %v, %v", resp, err)
			}
			for _, c := range resp.Msg.GetEngineKeys() {
				if c.GetRuns() != 0 || !strings.HasPrefix(c.GetRunsUnavailableReason(), tc.reason) {
					t.Errorf("count = %v, want reason %q", c, tc.reason)
				}
			}
		})
	}
}

// A namespace that selects no key still lists what it stored, none current;
// a namespace with no stamp has no rotate_after; a store that fails is
// unavailable; encryption off is a precondition.
func TestListPayloadKeys_Edges(t *testing.T) {
	ctx := context.Background()
	w, _, _ := rewrapWorld(t)
	w.none = true
	s := adminService(t, w, nil)
	resp, err := s.ListPayloadKeys(ctx, req(&orkstackv1.ListPayloadKeysRequest{Namespace: "payments"}))
	if err != nil || len(resp.Msg.GetKeys()) != 1 || resp.Msg.GetKeys()[0].GetCurrent() || resp.Msg.GetRotateAfter() != nil {
		t.Fatalf("no selected key: %v, %v", resp, err)
	}
	w.store.listErr = errors.New("store away")
	if _, err := s.ListPayloadKeys(ctx, req(&orkstackv1.ListPayloadKeysRequest{Namespace: "payments"})); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("a store that cannot list = %v", err)
	}
	if _, err := s.ListPayloadKeys(ctx, req(&orkstackv1.ListPayloadKeysRequest{Namespace: "Bad Name"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("a bad namespace = %v", err)
	}
	if _, err := (&Service{}).ListPayloadKeys(ctx, req(&orkstackv1.ListPayloadKeysRequest{})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("encryption off = %v", err)
	}
}

// RotatePayloadKey records the stamp and answers it; this engine drops its
// key at once.
func TestRotatePayloadKey(t *testing.T) {
	ctx := context.Background()
	w, _, _ := rewrapWorld(t)
	w.keys.DataKey(ctx, "payments")
	held, _, _ := w.keys.DataKey(ctx, "payments")
	s := adminService(t, w, nil)
	resp, err := s.RotatePayloadKey(ctx, req(&orkstackv1.RotatePayloadKeyRequest{Namespace: "payments"}))
	if err != nil || !resp.Msg.GetRotateAfter().AsTime().Equal(w.store.stamp) || w.store.stamp.IsZero() {
		t.Fatalf("RotatePayloadKey = %v, %v; stamp %v", resp, err, w.store.stamp)
	}
	if next, _, _ := w.keys.DataKey(ctx, "payments"); next == held {
		t.Error("the engine that rotated kept its data key")
	}
	w.store.stampErr = errors.New("store away")
	if _, err := s.RotatePayloadKey(ctx, req(&orkstackv1.RotatePayloadKeyRequest{Namespace: "payments"})); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("a stamp that cannot be recorded = %v", err)
	}
	if _, err := (&Service{}).RotatePayloadKey(ctx, req(&orkstackv1.RotatePayloadKeyRequest{})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("encryption off = %v", err)
	}
}

// RewrapPayloadKeys answers what moved, what was current and what remains,
// and maps the namespace's own refusals to their codes.
func TestRewrapPayloadKeys(t *testing.T) {
	ctx := context.Background()
	w, _, _ := rewrapWorld(t)
	s := adminService(t, w, nil)
	resp, err := s.RewrapPayloadKeys(ctx, req(&orkstackv1.RewrapPayloadKeysRequest{Namespace: "payments"}))
	if err != nil || resp.Msg.GetRewrapped() != 1 || resp.Msg.GetCurrent() != 0 || len(resp.Msg.GetRemaining()) != 0 {
		t.Fatalf("RewrapPayloadKeys = %v, %v", resp, err)
	}
	again, err := s.RewrapPayloadKeys(ctx, req(&orkstackv1.RewrapPayloadKeysRequest{Namespace: "payments"}))
	if err != nil || again.Msg.GetRewrapped() != 0 || again.Msg.GetCurrent() != 1 {
		t.Fatalf("a second RewrapPayloadKeys = %v, %v", again, err)
	}

	w, id, _ := rewrapWorld(t)
	w.keys.Allowed = func(k artifacts.PayloadKey) bool { return k.Key == newKeyName }
	s = adminService(t, w, nil)
	resp, err = s.RewrapPayloadKeys(ctx, req(&orkstackv1.RewrapPayloadKeysRequest{Namespace: "payments"}))
	rem := resp.Msg.GetRemaining()
	if err != nil || len(rem) != 1 || rem[0].GetId() != id || rem[0].GetReason() != "KeyNotAllowed" || rem[0].GetDetail() == "" {
		t.Fatalf("a key no longer allowed: %v, %v", resp, err)
	}

	w.none = true
	if _, err := s.RewrapPayloadKeys(ctx, req(&orkstackv1.RewrapPayloadKeysRequest{Namespace: "payments"})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("no selected key = %v", err)
	}
	w.none = false
	w.store.listErr = errors.New("store away")
	if _, err := s.RewrapPayloadKeys(ctx, req(&orkstackv1.RewrapPayloadKeysRequest{Namespace: "payments"})); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("a store that cannot list = %v", err)
	}
	if _, err := (&Service{}).RewrapPayloadKeys(ctx, req(&orkstackv1.RewrapPayloadKeysRequest{})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("encryption off = %v", err)
	}
}

// RewrapScheduleKeys is refused until a schedule holds a key. TEMPORARY, ON
// PURPOSE: S15's schedule sealing (E105 W3r) gives schedules keys and must
// REMOVE this test together with the refusal it pins, and add the rewrap of
// a schedule's key and its tests in their place.
func TestRewrapScheduleKeys_IsRefusedUntilASchedulesHoldsAKey(t *testing.T) {
	w, _, _ := rewrapWorld(t)
	s := adminService(t, w, nil)
	_, err := s.RewrapScheduleKeys(context.Background(), req(&orkstackv1.RewrapScheduleKeysRequest{Namespace: "payments"}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || err == nil || !strings.Contains(err.Error(), "no schedule holds a key yet") {
		t.Fatalf("RewrapScheduleKeys = %v, want FAILED_PRECONDITION: no schedule holds a key yet", err)
	}
	if _, err := (&Service{}).RewrapScheduleKeys(context.Background(), req(&orkstackv1.RewrapScheduleKeysRequest{})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("RewrapScheduleKeys with encryption off = %v", err)
	}
}

// A read RPC writes nothing: ListPayloadKeys and the namespace check of a
// rotation read the namespace's policy without ever making its id.
func TestPayloadKeyAdmin_ReadsThePolicyWithoutWritingAnId(t *testing.T) {
	ctx := context.Background()
	w, _, _ := rewrapWorld(t)
	var writes int
	read := w.keys.Policy
	w.keys.Policy = func(ctx context.Context, ns string) (*artifacts.PayloadKey, string, error) {
		writes++
		return read(ctx, ns)
	}
	w.keys.PolicyRead = read
	s := adminService(t, w, nil)
	if _, err := s.ListPayloadKeys(ctx, req(&orkstackv1.ListPayloadKeysRequest{Namespace: "payments"})); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RotatePayloadKey(ctx, req(&orkstackv1.RotatePayloadKeyRequest{Namespace: "payments"})); err != nil {
		t.Fatal(err)
	}
	if writes != 0 {
		t.Fatalf("the writing policy was asked %d times by a list and a rotation", writes)
	}
}

// A rotation of a namespace that does not exist is NOT_FOUND, and records no
// stamp.
func TestRotatePayloadKey_RefusesAMissingNamespace(t *testing.T) {
	w, _, _ := rewrapWorld(t)
	w.keys.PolicyRead = func(context.Context, string) (*artifacts.PayloadKey, string, error) {
		return nil, "", connect.NewError(connect.CodeNotFound, errors.New("namespace \"ghost\" does not exist"))
	}
	_, err := adminService(t, w, nil).RotatePayloadKey(context.Background(), req(&orkstackv1.RotatePayloadKeyRequest{Namespace: "ghost"}))
	if connect.CodeOf(err) != connect.CodeNotFound || !w.store.stamp.IsZero() {
		t.Fatalf("RotatePayloadKey = %v, stamp %v", err, w.store.stamp)
	}
}

// A namespace that holds 9000 stored keys or more is not rotated: each
// rotation adds one, and the list is capped at 10000. The refusal names the
// cap and says what to do.
func TestRotatePayloadKey_RefusesANamespaceNearTheCap(t *testing.T) {
	ctx := context.Background()
	w, _, _ := rewrapWorld(t)
	s := adminService(t, w, nil)
	w.store.extra = rotateRefusedAtKeys - 2
	if _, err := s.RotatePayloadKey(ctx, req(&orkstackv1.RotatePayloadKeyRequest{Namespace: "payments"})); err != nil {
		t.Fatalf("below the line: %v", err)
	}
	w.store.extra = rotateRefusedAtKeys
	_, err := s.RotatePayloadKey(ctx, req(&orkstackv1.RotatePayloadKeyRequest{Namespace: "payments"}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || err == nil || !strings.Contains(err.Error(), "10000") || !strings.Contains(err.Error(), "rewrap") {
		t.Fatalf("at the line = %v", err)
	}
}

// What a store or provider failure says to the caller holds no bucket,
// endpoint or address; the engine's log has all of it.
func TestPayloadKeyAdmin_ErrorsDoNotLeakTheStore(t *testing.T) {
	ctx := context.Background()
	w, _, _ := rewrapWorld(t)
	l := &logBuffer{}
	s := adminService(t, w, nil)
	s.logger = slog.New(slog.NewTextHandler(l, nil))
	w.store.listErr = errors.New("get s3://secret-bucket/metadata at https://10.1.2.3:9000: down")
	_, err := s.ListPayloadKeys(ctx, req(&orkstackv1.ListPayloadKeysRequest{Namespace: "payments"}))
	if connect.CodeOf(err) != connect.CodeUnavailable || err == nil || strings.Contains(err.Error(), "secret-bucket") || strings.Contains(err.Error(), "10.1.2.3") {
		t.Fatalf("ListPayloadKeys = %v", err)
	}
	if !strings.Contains(l.String(), "secret-bucket") {
		t.Fatalf("the log lacks the cause:\n%s", l.String())
	}
}

// A namespace past the list's cap, or holding an object that is no data key,
// is a failed precondition with words that say what to do, never an outage, on
// the list and on the rewrap.
func TestPayloadKeyAdmin_TheListsRefusalsAreNotOutages(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		err  error
		want []string
	}{
		"too many": {fmt.Errorf("artifacts: namespace %q holds more than 10000 payload keys: %w", "payments", artifacts.ErrTooManyPayloadKeys),
			[]string{"10000", "rewrap", "prune"}},
		"not a key": {fmt.Errorf("artifacts: metadata/identity/payload-keys/payments/junk.txt is not a payload key: %w", artifacts.ErrInvalidRecordKey),
			[]string{"junk.txt", "not a data key"}},
	} {
		t.Run(name, func(t *testing.T) {
			w, _, _ := rewrapWorld(t)
			w.store.listErr = tc.err
			s := adminService(t, w, nil)
			_, lerr := s.ListPayloadKeys(ctx, req(&orkstackv1.ListPayloadKeysRequest{Namespace: "payments"}))
			_, rerr := s.RewrapPayloadKeys(ctx, req(&orkstackv1.RewrapPayloadKeysRequest{Namespace: "payments"}))
			for op, err := range map[string]error{"list": lerr, "rewrap": rerr} {
				if connect.CodeOf(err) != connect.CodeFailedPrecondition {
					t.Fatalf("%s = %v, want FAILED_PRECONDITION", op, err)
				}
				for _, w := range tc.want {
					if !strings.Contains(err.Error(), w) {
						t.Errorf("%s: %q lacks %q", op, err, w)
					}
				}
			}
		})
	}
}

// A rewrap whose context ends partway answers what it moved, says to repeat
// it, and audits the counts.
func TestRewrapPayloadKeys_ACancelledContextNamesWhatMoved(t *testing.T) {
	w, _, _ := rewrapWorld(t)
	w.keys.Rotate = time.Nanosecond
	w.now = w.now.Add(time.Second)
	w.policy.Key = oldKeyName
	if _, _, err := w.keys.DataKey(context.Background(), "payments"); err != nil {
		t.Fatal(err)
	}
	w.policy.Key = newKeyName
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.stub.encrypt = func(string) error { cancel(); return nil }
	note := &auditNote{}
	_, err := adminService(t, w, nil).RewrapPayloadKeys(context.WithValue(ctx, auditNoteKey{}, note),
		req(&orkstackv1.RewrapPayloadKeysRequest{Namespace: "payments"}))
	if err == nil || !strings.Contains(err.Error(), "1 rewrapped, 0 already current and 0 remaining before it stopped; repeat the rewrap") {
		t.Fatalf("RewrapPayloadKeys = %v", err)
	}
	if !strings.Contains(note.always, "rewrapped=1 current=0 remaining=0 stopped") {
		t.Fatalf("audit note = %q", note.always)
	}
}

// TestRewrapPayloadKeysResponse_ListsAThousandAndCountsAll: a rewrap that
// leaves more keys than an answer lists names the first 1000 and says how
// many there are in all; one that leaves fewer lists them all.
func TestRewrapPayloadKeysResponse_ListsAThousandAndCountsAll(t *testing.T) {
	for _, tc := range []struct{ left, listed int }{{0, 0}, {3, 3}, {1000, 1000}, {1500, 1000}} {
		res := RewrapResult{Rewrapped: 2, Current: 1}
		for i := range tc.left {
			res.Remaining = append(res.Remaining, RewrapRemaining{ID: fmt.Sprintf("pk_%d", i), Reason: "KeyNotAllowed"})
		}
		out := rewrapPayloadKeysResponse(res)
		if len(out.GetRemaining()) != tc.listed || out.GetRemainingTotal() != int64(tc.left) {
			t.Errorf("%d left: listed %d (want %d), total %d", tc.left, len(out.GetRemaining()), tc.listed, out.GetRemainingTotal())
		}
		if out.GetRewrapped() != 2 || out.GetCurrent() != 1 {
			t.Errorf("%d left: counts %v", tc.left, out)
		}
		if tc.listed > 0 && out.GetRemaining()[0].GetId() != "pk_0" {
			t.Errorf("%d left: the list does not start with the first key: %v", tc.left, out.GetRemaining()[0])
		}
	}
}
