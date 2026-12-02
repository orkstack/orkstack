// Command provider-go is the Go provider fixture (docs/PROVIDER_CONTRACT.md):
// test/fixtures/provider-bash/entry.sh's ordinary operations, written with
// the standard library and nothing of OrkStack's. One operation, files in,
// files out, an exit.
package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	ask    = "/orkstack/service/ask/lanes/0"
	answer = "/orkstack/service/answer"
	state  = "/orkstack/service/state"
	input  = "/orkstack/input"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	for _, dir := range []string{filepath.Join(answer, "tmp"), filepath.Join(answer, "lanes", "0")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	var req struct {
		Op      string `json:"op"`
		Locator string `json:"locator"`
	}
	if err := readJSON(filepath.Join(ask, "request.json"), &req); err != nil {
		return err
	}
	var config struct {
		Secrets         map[string]map[string]string `json:"secrets"`
		LifetimeSeconds *int                         `json:"lifetimeSeconds"`
	}
	if err := readJSON(filepath.Join(input, "config.json"), &config); err != nil {
		return err
	}
	lifetime := 3600
	if config.LifetimeSeconds != nil {
		lifetime = *config.LifetimeSeconds
	}
	switch req.Op {
	case "secret":
		sub, err := subject()
		if err != nil {
			return err
		}
		value, ok := config.Secrets[sub][req.Locator]
		if !ok {
			return result(`{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"not_found","code":"NO_SUCH_SECRET"}}`)
		}
		if err := file("file-01", value); err != nil {
			return err
		}
		return result(`{"schemaVersion":1,"seq":1,"ok":true,"files":[{"name":"value"}]}`)
	case "credential", "renew":
		var ctx struct {
			Namespace string `json:"namespace"`
		}
		if err := readJSON(filepath.Join(input, "service.json"), &ctx); err != nil {
			return err
		}
		if req.Op == "credential" {
			if err := os.WriteFile(filepath.Join(state, "namespace"), []byte(ctx.Namespace), 0o600); err != nil {
				return err
			}
		}
		ns, err := os.ReadFile(filepath.Join(state, "namespace"))
		if err != nil {
			return result(`{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"invalid","code":"NO_LOGIN_STATE"}}`)
		}
		password := make([]byte, 18)
		if _, err := rand.Read(password); err != nil {
			return err
		}
		if err := file("file-01", base64.RawURLEncoding.EncodeToString(password)); err != nil {
			return err
		}
		if err := file("file-02", string(ns)); err != nil {
			return err
		}
		return result(`{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":` + strconv.Itoa(lifetime) +
			`,"files":[{"name":"password","secret":true},{"name":"namespace","plain":true}]}`)
	case "close":
		return result(`{"schemaVersion":1,"seq":1,"ok":true}`)
	}
	return result(`{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"invalid","code":"UNKNOWN_OPERATION"}}`)
}

// subject is the token's sub: the fixture reads only the payload.
func subject() (string, error) {
	token, err := os.ReadFile(filepath.Join(ask, "token"))
	if err != nil {
		return "", err
	}
	parts := strings.Split(strings.TrimSpace(string(token)), ".")
	if len(parts) != 3 {
		return "", fmt.Errorf("the token is not a JWT")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", err
	}
	var claims struct {
		Sub string `json:"sub"`
	}
	return claims.Sub, json.Unmarshal(payload, &claims)
}

func readJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// file writes one of the answer's files: staged, then renamed into place.
func file(name, body string) error {
	tmp := filepath.Join(answer, "tmp", name)
	if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(answer, "lanes", "0", name))
}

// result writes result.json last, which closes the exchange.
func result(body string) error {
	return file("result.json", body)
}
