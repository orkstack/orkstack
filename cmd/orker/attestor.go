package main

import (
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/orker"
)

// attestedTokenLife is the longest an attestor's token should live: a
// copied token is worth its life (e63-design.md §3.3, §4.3).
const attestedTokenLife = 10 * time.Minute

// checkAttestor is the Orker's own boot check of an attested credential
// (e63-design.md §4.3): the attestor the engine named is the one
// orker.engine.auth.attestor says; the engine does not refuse this Orker at
// its pool or at every pool; and a token that lives longer than ten minutes
// is warned of. Its arguments are the settings and the engine's answer.
func checkAttestor(s orker.EngineSettings, who *orkstackv1.GetSigninResponse, logger *slog.Logger) error {
	if s.Attestor != "" && who.GetAttestor() != s.Attestor {
		named := who.GetAttestor()
		if named == "" {
			named = "none"
		}
		return fmt.Errorf("orker.engine.auth.attestor (%s) is %q and the engine names this credential's attestor %q: "+
			"give the Orker its attestor's token (its audience, its file), or unset the setting", orker.EngineAuthAttestorVar, s.Attestor, named)
	}
	for _, r := range who.GetOrkerRefusals() {
		switch r.GetPool() {
		case "":
			return fmt.Errorf("the engine refuses this Orker's credential at every pool (%s): it does not start", r.GetReason())
		case s.Pool:
			return fmt.Errorf("the engine refuses this Orker's credential at pool %q (%s): it does not start", r.GetPool(), r.GetReason())
		}
	}
	if s.Method == orker.EngineAuthTokenFile && who.GetAttestor() != "" {
		if life, ok := tokenLife(s.TokenFile); ok && life > attestedTokenLife {
			logger.Warn("this Orker's attested token lives longer than ten minutes: a copy of it is worth that long",
				"seconds", int64(life/time.Second), "file", s.TokenFile)
		}
	}
	return nil
}

// tokenLife is how long the JWT in path says it lives (exp − iat), read and
// never verified: the engine verified it. ok is false for a file that holds
// no such token.
func tokenLife(path string) (time.Duration, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	parts := strings.Split(strings.TrimSpace(string(raw)), ".")
	if len(parts) != 3 {
		return 0, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return 0, false
	}
	var claims struct {
		IssuedAt  int64 `json:"iat"`
		ExpiresAt int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.IssuedAt == 0 || claims.ExpiresAt <= claims.IssuedAt {
		return 0, false
	}
	return time.Duration(claims.ExpiresAt-claims.IssuedAt) * time.Second, true
}
