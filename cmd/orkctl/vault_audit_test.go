package main

import (
	"bufio"
	"bytes"
	"encoding/json/v2"
	"testing"
)

// vaultAuditLogins counts, in the JSON lines a Vault file audit device wrote,
// the responses to logins at auth/jwt/login and to login renewals at
// auth/token/renew-self: those refused, and those answered. Vault records a
// refusal two ways: an error of its own (a renewal of a role that is gone) in
// the entry's error, and a refusal the JWT method answered 400 (a role that
// is gone at login) in response.data.error, HMAC'd as every value is. Lines
// that are not such entries are skipped.
func vaultAuditLogins(out []byte) (refused, answered int) {
	lines := bufio.NewScanner(bytes.NewReader(out))
	lines.Buffer(make([]byte, 1<<20), 1<<20)
	for lines.Scan() {
		var entry struct {
			Type    string `json:"type"`
			Error   string `json:"error"`
			Request struct {
				Path string `json:"path"`
			} `json:"request"`
			Response struct {
				Data struct {
					Error string `json:"error"`
				} `json:"data"`
			} `json:"response"`
		}
		// A refresh renews its login, and logs in again only when it cannot:
		// a role taken away is refused at either.
		if json.Unmarshal(lines.Bytes(), &entry) != nil || entry.Type != "response" ||
			(entry.Request.Path != "auth/jwt/login" && entry.Request.Path != "auth/token/renew-self") {
			continue
		}
		if entry.Error != "" || entry.Response.Data.Error != "" {
			refused++
		} else {
			answered++
		}
	}
	return refused, answered
}

// TestVaultAuditLogins_CountsEitherKindOfRefusal: a refusal is counted whether
// Vault recorded it as an error of its own or as the JWT method's 400, as the
// entries of a real Vault (v1.21, its jwt v0.27.2) read; an answered login and
// other entries are not refusals.
func TestVaultAuditLogins_CountsEitherKindOfRefusal(t *testing.T) {
	const (
		loginRefused  = `{"auth":{"token_type":"default"},"request":{"operation":"update","path":"auth/jwt/login"},"response":{"data":{"error":"hmac-sha256:35e8cbe1c1e2543097b89b987f4ccf01488a8cae343ecb458725af274a84102f"},"mount_type":"jwt"},"time":"2026-12-03T05:30:00.326562353Z","type":"response"}`
		loginRequest  = `{"auth":{"token_type":"default"},"request":{"operation":"update","path":"auth/jwt/login"},"time":"2026-12-03T05:30:00.326376979Z","type":"request"}`
		renewRefused  = `{"auth":{"token_type":"service"},"error":"1 error occurred:\n\t* failed to renew entry: role app does not exist during renewal\n\n","request":{"operation":"update","path":"auth/token/renew-self"},"response":{},"time":"2026-12-03T05:27:18.350156001Z","type":"response"}`
		loginAnswered = `{"auth":{"client_token":"hmac-sha256:aa","token_type":"service"},"request":{"operation":"update","path":"auth/jwt/login"},"response":{"auth":{"client_token":"hmac-sha256:aa"}},"time":"2026-12-03T05:26:09.342303986Z","type":"response"}`
		kvRead        = `{"request":{"operation":"read","path":"kv/app"},"response":{},"type":"response"}`
	)
	out := []byte(loginRequest + "\n" + loginRefused + "\n" + renewRefused + "\n" + loginAnswered + "\n" + kvRead + "\nnot JSON, a line of Vault's own log\n")
	if refused, answered := vaultAuditLogins(out); refused != 2 || answered != 1 {
		t.Fatalf("counted %d refused and %d answered; want the login's and the renewal's refusals, and one answered", refused, answered)
	}
}
