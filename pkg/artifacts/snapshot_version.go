package artifacts

import "strings"

// sameVersion reports whether two store version tokens name the same object
// bytes. S3 answers an ETag as a quoted string, some gateways or proxies
// answer a weak ETag ("W/…"), and letter case may differ, so surrounding
// quotes, a surrounding weak prefix, surrounding space and case are ignored.
// An empty token on either side never matches: no version cannot be compared.
func sameVersion(a, b string) bool {
	return normalizeVersion(a) != "" && normalizeVersion(a) == normalizeVersion(b)
}

// SameVersion is sameVersion for callers outside this package.
func SameVersion(a, b string) bool { return sameVersion(a, b) }

func normalizeVersion(v string) string {
	v = strings.TrimSpace(v)
	if len(v) >= 2 && (v[:2] == "W/" || v[:2] == "w/") {
		v = v[2:]
	}
	v = strings.TrimSpace(v)
	v = strings.Trim(v, `"`)
	v = strings.TrimSpace(v)
	return strings.ToLower(v)
}
