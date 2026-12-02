package temporalconn

import (
	"bytes"
	"strings"
	"testing"
)

// FuzzLoadAPIKey: the key is the file's content without surrounding white
// space; a file of white space alone, or a key with a byte a header cannot
// carry, is refused with words of its own.
func FuzzLoadAPIKey(f *testing.F) {
	f.Add([]byte("key\n"))
	f.Add([]byte(" \r\n"))
	f.Add([]byte("a b\tc\r\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := loadAPIKey([][]byte{data})
		want := string(bytes.TrimSpace(data))
		if want == "" {
			if err == nil || err.Error() != refusal(SettingAPIKeyFile, "the file is empty").Error() {
				t.Fatalf("white space alone: err = %v, want the empty-file refusal", err)
			}
			return
		}
		printable := true
		for i := 0; i < len(want); i++ {
			if want[i] < 0x21 || want[i] > 0x7e {
				printable = false
			}
		}
		if !printable {
			if err == nil || !strings.HasPrefix(err.Error(), SettingAPIKeyFile+" (ORK_TEMPORAL_API_KEY_FILE): holds a character a request header cannot carry") {
				t.Fatalf("loadAPIKey(%q) = %q, %v; want the fixed refusal", data, got.key, err)
			}
			return
		}
		if err != nil || got.key != want {
			t.Fatalf("loadAPIKey(%q) = %q, %v; want %q", data, got.key, err, want)
		}
	})
}

// FuzzSettingsFromEnv: a path or server name of white space alone is
// refused, never read as unset; every other comes back trimmed and otherwise
// as written; enabled is read only as true, false, 1 or 0, any
// other value refused naming the setting and never echoing more than the
// value itself.
func FuzzSettingsFromEnv(f *testing.F) {
	f.Add("true", " /ca.pem ", "temporal")
	f.Add("", "", "")
	f.Add("yes", "/x", "\t")
	f.Add("FALSE", "a", "b")
	f.Fuzz(func(t *testing.T, enabled, path, name string) {
		env := map[string]string{
			"ORK_TEMPORAL_TLS_ENABLED":     enabled,
			"ORK_TEMPORAL_TLS_CA_FILE":     path,
			"ORK_TEMPORAL_TLS_SERVER_NAME": name,
		}
		s, err := SettingsFromEnv(func(k string) string { return env[k] })
		for _, v := range []struct{ setting, raw string }{{SettingCAFile, path}, {SettingServerName, name}} {
			if v.raw != "" && strings.TrimSpace(v.raw) == "" {
				if err == nil || !strings.Contains(err.Error(), "white space alone") {
					t.Fatalf("%s of white space alone: err = %v, want a refusal", v.setting, err)
				}
				return
			}
		}
		switch strings.ToLower(strings.TrimSpace(enabled)) {
		case "", "true", "1", "false", "0":
			if err != nil {
				t.Fatalf("enabled %q refused: %v", enabled, err)
			}
		default:
			if err == nil || !strings.HasPrefix(err.Error(), SettingEnabled+" (ORK_TEMPORAL_TLS_ENABLED): ") {
				t.Fatalf("enabled %q: err = %v, want a refusal naming the setting", enabled, err)
			}
			return
		}
		if s.CAFile != strings.TrimSpace(path) || s.ServerName != strings.TrimSpace(name) {
			t.Fatalf("SettingsFromEnv = %+v from path %q, name %q", s, path, name)
		}
		switch strings.ToLower(strings.TrimSpace(enabled)) {
		case "":
			if s.Enabled != nil {
				t.Fatal("an unset enabled came back set")
			}
		case "true", "1":
			if s.Enabled == nil || !*s.Enabled {
				t.Fatal("enabled true came back otherwise")
			}
		default:
			if s.Enabled == nil || *s.Enabled {
				t.Fatal("enabled false came back otherwise")
			}
		}
	})
}
