package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
)

// TestRenderPayloadKeys: one row a stored data key with what wraps it and
// whether that is the selected key, then each engine key's counts with the
// reason of any it could not give, then when the namespace was rotated.
func TestRenderPayloadKeys(t *testing.T) {
	at := timestamppb.New(time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC))
	var out bytes.Buffer
	renderPayloadKeys(&out, &orkstackv1.ListPayloadKeysResponse{
		Keys: []*orkstackv1.PayloadKeyInfo{
			{Id: "pk_old", CreatedAt: at, Provider: "kms", Principal: "role-a", Key: "alias/old", By: "engine-1"},
			{Id: "pk_new", CreatedAt: at, Provider: "kms", Principal: "role-b", Key: "alias/new", Current: true, By: "engine-2", RewrappedAt: at},
		},
		EngineKeys: []*orkstackv1.PayloadEngineKeyCount{
			{EngineKeyId: "ek1", Runs: 7, SchedulesUnavailableReason: "no schedule holds a key yet"},
			{EngineKeyId: "ek2", RunsUnavailableReason: "the cluster does not index runs by their payload key", SchedulesUnavailableReason: "no schedule holds a key yet"},
		},
		RotateAfter: at,
	})
	text := out.String()
	for _, want := range []string{"ID", "pk_old", "alias/old", "pk_new", "alias/new", "engine-2", "yes", "2026-12-03T12:00:00Z",
		"ek1", "7", "ek2", "the cluster does not index runs by their payload key", "no schedule holds a key yet", "Rotated: 2026-12-03T12:00:00Z"} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "wrapped") {
		t.Errorf("the table holds wrapped bytes:\n%s", text)
	}
}

// A namespace with no stored key, never rotated, says so in plain words.
func TestRenderPayloadKeys_None(t *testing.T) {
	var out bytes.Buffer
	renderPayloadKeys(&out, &orkstackv1.ListPayloadKeysResponse{})
	if !strings.Contains(out.String(), "No data key is stored for this namespace") || !strings.Contains(out.String(), "never rotated") {
		t.Fatalf("empty: %s", out.String())
	}
}

// TestRenderRewrap: how many moved and were current, and each key that
// stays, with why; a clean rewrap says nothing remains.
func TestRenderRewrap(t *testing.T) {
	var out bytes.Buffer
	renderRewrap(&out, 2, 1, 1, []rewrapRow{{ID: "pk_a", Reason: "KeyNotAllowed", Detail: "its key is no longer allowed"}})
	for _, want := range []string{"Re-wrapped: 2", "Already current: 1", "Remaining: 1", "pk_a", "KeyNotAllowed", "its key is no longer allowed"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q:\n%s", want, out.String())
		}
	}
	out.Reset()
	renderRewrap(&out, 0, 3, 0, nil)
	if !strings.Contains(out.String(), "Remaining: none") {
		t.Fatalf("clean: %s", out.String())
	}
}

// TestRenderRewrap_SaysHowManyMoreThanItLists: an answer that lists fewer
// keys than remain says how many more there are, and the command's failure
// counts them all.
func TestRenderRewrap_SaysHowManyMoreThanItLists(t *testing.T) {
	var out bytes.Buffer
	renderRewrap(&out, 0, 0, 1500, []rewrapRow{{ID: "pk_a", Reason: "KeyNotAllowed"}})
	for _, want := range []string{"Remaining: 1500", "pk_a", "and 1499 more"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q:\n%s", want, out.String())
		}
	}
	if err := remainingError(1500); err == nil || !strings.Contains(err.Error(), "1500 keys remain") {
		t.Errorf("remainingError(1500) = %v", err)
	}
}

// A detail is a provider's or the store's words: a terminal never obeys one.
func TestRenderRewrap_EscapesWhatATerminalCouldObey(t *testing.T) {
	var out bytes.Buffer
	renderRewrap(&out, 0, 0, 1, []rewrapRow{{ID: "pk_a", Reason: "X\x1b[2J", Detail: "bad\x1b]0;title\x07"}})
	if strings.ContainsAny(out.String(), "\x1b\x07") {
		t.Fatalf("an escape reached the terminal: %q", out.String())
	}
}

type rewrapServer struct {
	orkstackv1connect.UnimplementedIdentityServiceHandler
	remaining []*orkstackv1.PayloadKeyRemaining
}

func (s *rewrapServer) RewrapPayloadKeys(context.Context, *connect.Request[orkstackv1.RewrapPayloadKeysRequest]) (*connect.Response[orkstackv1.RewrapPayloadKeysResponse], error) {
	return connect.NewResponse(&orkstackv1.RewrapPayloadKeysResponse{Rewrapped: 1, Current: 2, Remaining: s.remaining}), nil
}

func (s *rewrapServer) RewrapScheduleKeys(context.Context, *connect.Request[orkstackv1.RewrapScheduleKeysRequest]) (*connect.Response[orkstackv1.RewrapScheduleKeysResponse], error) {
	return connect.NewResponse(&orkstackv1.RewrapScheduleKeysResponse{Remaining: []*orkstackv1.ScheduleKeyRemaining{{ScheduleId: "s1", Reason: "X"}}}), nil
}

// A rewrap that leaves a key under another key prints its report and then
// fails, in --json too: a script that removes the old key from allowed_keys
// next must not go on. One that leaves none succeeds.
func TestAdminPayloadKeysRewrap_FailsWhileKeysRemain(t *testing.T) {
	for name, tc := range map[string]struct {
		args      []string
		remaining []*orkstackv1.PayloadKeyRemaining
		fails     bool
	}{
		"keys remain":            {[]string{"admin", "payload-keys", "rewrap", "payments"}, []*orkstackv1.PayloadKeyRemaining{{Id: "pk_a", Reason: "KeyNotAllowed"}}, true},
		"keys remain, json":      {[]string{"admin", "payload-keys", "rewrap", "payments", "--json"}, []*orkstackv1.PayloadKeyRemaining{{Id: "pk_a", Reason: "KeyNotAllowed"}}, true},
		"none remain":            {[]string{"admin", "payload-keys", "rewrap", "payments"}, nil, false},
		"schedules remain":       {[]string{"admin", "payload-keys", "rewrap-schedules", "payments"}, nil, true},
		"schedules remain, json": {[]string{"admin", "payload-keys", "rewrap-schedules", "payments", "--json"}, nil, true},
	} {
		t.Run(name, func(t *testing.T) {
			_, handler := orkstackv1connect.NewIdentityServiceHandler(&rewrapServer{remaining: tc.remaining})
			srv := httptest.NewUnstartedServer(handler)
			srv.Config.Protocols = new(http.Protocols)
			srv.Config.Protocols.SetHTTP1(true)
			srv.Config.Protocols.SetUnencryptedHTTP2(true)
			srv.Start()
			defer srv.Close()
			got := runCLIWithInput(t, srv.URL, strings.NewReader(""), tc.args...)
			if tc.fails != (got.code != exitOK) {
				t.Fatalf("exit %d, stderr %q; want failure %t", got.code, got.stderr, tc.fails)
			}
			if tc.fails && !strings.Contains(got.stderr, "remain under another key; repeat the rewrap before removing the old key") {
				t.Errorf("stderr = %q", got.stderr)
			}
			if !strings.Contains(got.stdout, "1") {
				t.Errorf("the report was not printed: %q", got.stdout)
			}
		})
	}
}
