package main

import (
	"strings"
	"testing"
)

func TestSplitActivateClaimProtocol(t *testing.T) {
	cases := []struct {
		name        string
		args        []string
		wantReq     bool
		wantPath    string
		wantDrained bool
		wantRest    []string
		wantErr     string
	}{
		{name: "no activation args", args: []string{"--config", "x"}, wantRest: []string{"--config", "x"}},
		{name: "confirm old drained defaults fresh", args: []string{"--activate-idempotency-protocol", "--confirm-old-drained", "--config", "x"},
			wantReq: true, wantPath: "fresh", wantDrained: true, wantRest: []string{"--config", "x"}},
		{name: "drained alias accepted", args: []string{"--activate-idempotency-protocol", "--drained"},
			wantReq: true, wantPath: "fresh", wantDrained: true},
		{name: "explicit census path", args: []string{"--activate-idempotency-protocol", "--idempotency-protocol-path", "legacy-census", "--confirm-old-drained"},
			wantReq: true, wantPath: "legacy-census", wantDrained: true},
		{name: "equals path", args: []string{"--activate-idempotency-protocol", "--idempotency-protocol-path=natural-drain", "--confirm-old-drained"},
			wantReq: true, wantPath: "natural-drain", wantDrained: true},
		{name: "activation value form", args: []string{"--activate-idempotency-protocol=natural-drain", "--confirm-old-drained"},
			wantReq: true, wantPath: "natural-drain", wantDrained: true},
		{name: "missing drained", args: []string{"--activate-idempotency-protocol"}, wantErr: "--confirm-old-drained"},
		{name: "unknown path", args: []string{"--activate-idempotency-protocol", "--confirm-old-drained", "--idempotency-protocol-path", "bogus"},
			wantErr: "not fresh, legacy-census or natural-drain"},
		{name: "path missing value", args: []string{"--activate-idempotency-protocol", "--confirm-old-drained", "--idempotency-protocol-path"},
			wantErr: "requires a value"},
		{name: "stray drained", args: []string{"--confirm-old-drained"}, wantErr: "belong to --activate-idempotency-protocol"},
		{name: "stray path", args: []string{"--idempotency-protocol-path", "fresh"}, wantErr: "belong to --activate-idempotency-protocol"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, rest, err := splitActivateClaimProtocol(tc.args)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if got.requested != tc.wantReq || got.path != tc.wantPath || got.drained != tc.wantDrained {
				t.Fatalf("parsed = %+v, want requested=%v path=%q drained=%v", got, tc.wantReq, tc.wantPath, tc.wantDrained)
			}
			if strings.Join(rest, " ") != strings.Join(tc.wantRest, " ") {
				t.Fatalf("rest = %v, want %v", rest, tc.wantRest)
			}
		})
	}
}
