package image

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
)

var resultCases = []struct {
	name, op, raw string
	lim           Limits
	// want is "" for an answer, "violation", or a refusal's code.
	want string
}{
	{"a secret", OpSecret, `{"schemaVersion":1,"seq":1,"ok":true,"files":[{"name":"value"}]}`, Limits{}, ""},
	{"a credential", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":3600,"handle":"lease/abc","files":[{"name":"config","plain":true},{"name":"credentials.json","secret":true}]}`, Limits{MaxLifetime: time.Hour}, ""},
	{"a renew that reissues", OpRenew, `{"schemaVersion":1,"seq":1,"ok":true,"reissue":true}`, Limits{}, ""},
	{"a renew that extends", OpRenew, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":60,"files":[{"name":"password"}]}`, Limits{MaxLifetime: time.Hour}, ""},
	{"a close", OpClose, `{"schemaVersion":1,"seq":1,"ok":true}`, Limits{}, ""},
	{"a refusal", OpCredential, `{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"refused","code":"PERMISSION_DENIED"}}`, Limits{}, "PERMISSION_DENIED"},
	{"a credential that never expires, unbounded", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":0,"files":[{"name":"k"}]}`, Limits{}, ""},
	{"a credential that never expires, bounded", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":0,"files":[{"name":"k"}]}`, Limits{MaxLifetime: time.Hour}, "LIFETIME_UNBOUNDED"},
	{"a credential over max_lifetime", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":3601,"files":[{"name":"k"}]}`, Limits{MaxLifetime: time.Hour}, "LIFETIME_OVER_MAX"},

	{"not JSON", OpSecret, `{`, Limits{}, "violation"},
	{"two values", OpClose, `{"schemaVersion":1,"seq":1,"ok":true}{}`, Limits{}, "violation"},
	{"a key twice", OpClose, `{"schemaVersion":1,"seq":1,"seq":1,"ok":true}`, Limits{}, "violation"},
	{"an unknown key", OpClose, `{"schemaVersion":1,"seq":1,"ok":true,"message":"hi"}`, Limits{}, "violation"},
	{"schemaVersion 2", OpClose, `{"schemaVersion":2,"seq":1,"ok":true}`, Limits{}, "violation"},
	{"seq 2", OpClose, `{"schemaVersion":1,"seq":2,"ok":true}`, Limits{}, "violation"},
	{"no ok", OpClose, `{"schemaVersion":1,"seq":1}`, Limits{}, "violation"},
	{"not ok, no error", OpCredential, `{"schemaVersion":1,"seq":1,"ok":false}`, Limits{}, "violation"},
	{"not ok, with files", OpCredential, `{"schemaVersion":1,"seq":1,"ok":false,"files":[{"name":"k"}],"error":{"class":"refused","code":"X"}}`, Limits{}, "violation"},
	{"an unknown class", OpCredential, `{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"denied","code":"X"}}`, Limits{}, "violation"},
	{"a code with a message", OpCredential, `{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"refused","code":"no such role foo"}}`, Limits{}, "violation"},
	{"ok with an error", OpClose, `{"schemaVersion":1,"seq":1,"ok":true,"error":{"class":"refused","code":"X"}}`, Limits{}, "violation"},
	{"seventeen files", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":6,"files":[` + strings.Repeat(`{"name":"f"},`, 16) + `{"name":"g"}]}`, Limits{}, "violation"},
	{"a name twice", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":6,"files":[{"name":"k"},{"name":"k"}]}`, Limits{}, "violation"},
	{"a path for a name", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":6,"files":[{"name":"../etc/passwd"}]}`, Limits{}, "violation"},
	{"secret and plain", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":6,"files":[{"name":"k","secret":true,"plain":true}]}`, Limits{}, "violation"},
	{"a secret named otherwise", OpSecret, `{"schemaVersion":1,"seq":1,"ok":true,"files":[{"name":"password"}]}`, Limits{}, "violation"},
	{"a secret with a lifetime", OpSecret, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":6,"files":[{"name":"value"}]}`, Limits{}, "violation"},
	{"a credential with no lifetime", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"files":[{"name":"k"}]}`, Limits{}, "violation"},
	{"a credential with no files", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":6}`, Limits{}, "violation"},
	{"a negative lifetime", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":-1,"files":[{"name":"k"}]}`, Limits{}, "violation"},
	{"a credential that reissues", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"reissue":true}`, Limits{}, "violation"},
	{"a reissue with files", OpRenew, `{"schemaVersion":1,"seq":1,"ok":true,"reissue":true,"files":[{"name":"k"}]}`, Limits{}, "violation"},
	{"a close with files", OpClose, `{"schemaVersion":1,"seq":1,"ok":true,"files":[{"name":"k"}]}`, Limits{}, "violation"},
	{"a handle with a newline", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":6,"handle":"a\nb","files":[{"name":"k"}]}`, Limits{}, "violation"},
	{"a long handle", OpCredential, `{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":6,"handle":"` + strings.Repeat("h", 257) + `","files":[{"name":"k"}]}`, Limits{}, "violation"},
	{"over 16 KiB", OpClose, `{"schemaVersion":1,"seq":1,"ok":true}` + strings.Repeat(" ", MaxResultBytes), Limits{}, "violation"},
}

// TestParseResult is result.json's rules (provider-contract.md §5.3, D2):
// an answer of the operation's shape, a refusal by class and code, a
// lifetime held to max_lifetime, and anything else a violation.
func TestParseResult(t *testing.T) {
	for _, c := range resultCases {
		t.Run(c.name, func(t *testing.T) {
			res, err := ParseResult([]byte(c.raw), c.op, c.lim)
			switch c.want {
			case "":
				if err != nil || res.Err != nil {
					t.Fatalf("ParseResult = %+v, %v; want an answer", res, err)
				}
			case "violation":
				if !errors.Is(err, ErrViolation) {
					t.Fatalf("ParseResult = %+v, %v; want a violation", res, err)
				}
			default:
				var pe *provider.Error
				if err != nil {
					if !errors.As(err, &pe) {
						t.Fatalf("ParseResult = %v; want a refusal %s", err, c.want)
					}
				} else {
					pe = res.Err
				}
				if pe == nil || pe.Code != c.want || pe.Class != provider.Refused {
					t.Fatalf("ParseResult = %+v, %v; want refused %s", res, err, c.want)
				}
			}
		})
	}
}

func TestParseResult_WhatItReads(t *testing.T) {
	res, err := ParseResult([]byte(resultCases[1].raw), OpCredential, Limits{MaxLifetime: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if res.Lifetime != time.Hour || res.Handle != "lease/abc" || len(res.Files) != 2 ||
		res.Files[0] != (File{Name: "config", Plain: true}) || res.Files[1] != (File{Name: "credentials.json", Secret: true}) {
		t.Fatalf("read %+v", res)
	}
	if LaneFile(1) != "file-01" || LaneFile(16) != "file-16" {
		t.Fatal("lane file names")
	}
}

// FuzzParseResult: no answer makes the parser panic; an accepted answer
// lists at most MaxFiles uniquely named files, never both secret and plain,
// a lifetime within the bound, a handle of printable ASCII, and a refusal's
// code of the code grammar.
func FuzzParseResult(f *testing.F) {
	for _, c := range resultCases {
		f.Add(c.raw, c.op, int64(c.lim.MaxLifetime/time.Second))
	}
	f.Fuzz(func(t *testing.T, raw, op string, maxSeconds int64) {
		if maxSeconds < 0 {
			maxSeconds = -maxSeconds
		}
		lim := Limits{MaxLifetime: time.Duration(maxSeconds%(1<<31)) * time.Second}
		res, err := ParseResult([]byte(raw), op, lim)
		if err != nil {
			return
		}
		if res.Err != nil {
			if !errorCodeShape.MatchString(res.Err.Code) {
				t.Fatalf("a refusal's code %q", res.Err.Code)
			}
			return
		}
		if len(res.Files) > MaxFiles || len(res.Handle) > maxHandleBytes || !printableASCII(res.Handle) {
			t.Fatalf("accepted %+v", res)
		}
		seen := map[string]bool{}
		for _, f := range res.Files {
			if seen[f.Name] || !fileNameShape.MatchString(f.Name) || (f.Secret && f.Plain) {
				t.Fatalf("accepted file %+v", f)
			}
			seen[f.Name] = true
		}
		if lim.MaxLifetime != 0 && (res.Lifetime <= 0 || res.Lifetime > lim.MaxLifetime) && (op == OpCredential || (op == OpRenew && !res.Reissue)) {
			t.Fatalf("accepted a lifetime of %s under max_lifetime %s", res.Lifetime, lim.MaxLifetime)
		}
	})
}
