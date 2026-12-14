package artifacts

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"errors"
	"io"
)

// recordPrefixBytes is how much of a record over its read ceiling is read to
// learn who owns it. A trigger record has carried its id and then its
// namespace as its first two members in every release, and both are bounded
// (an id's shape, a namespace's 200 bytes), so they lie well inside it.
const recordPrefixBytes = 4 << 10

// readRecordPrefix reads at most recordPrefixBytes from the start of the
// object at key. A missing object is errBlobNotFound.
func readRecordPrefix(ctx context.Context, b blobs, key string) ([]byte, error) {
	data, total, err := b.getRange(ctx, key, 0, recordPrefixBytes)
	if errors.Is(err, errBlobRange) && total > 0 && total < recordPrefixBytes {
		// The object was replaced by a shorter one since it was found too
		// large, and this backend refuses a range past its end (the local
		// one; S3 answers the bytes there are): read what there is, which
		// is then the whole of it.
		data, _, err = b.getRange(ctx, key, 0, total)
	}
	return data, err
}

// leadingStringMember reads the top-level member name of the JSON object
// whose first bytes are prefix, and reports its value when those bytes settle
// it: the member is a complete string, seen once, in an object that is well
// formed as far as prefix goes. Anything else (no object, a nested or later
// member, a value that is not a string or is cut off, a member named twice,
// malformed bytes) reports false: the caller decides nothing from it.
//
// It is how a record too large to read whole is still attributed to its
// owner. A prefix cut short can hide a later member of the same name, which a
// full decode would refuse; that is why only records whose writer puts the
// member first are read this way.
func leadingStringMember(prefix []byte, name string) (string, bool) {
	dec := jsontext.NewDecoder(bytes.NewReader(prefix)) // duplicate names are refused by default
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != '{' {
		return "", false
	}
	var (
		value string
		found bool
	)
	for {
		tok, err := dec.ReadToken()
		if err != nil {
			return memberAnswer(value, found && cutShort(err))
		}
		if tok.Kind() == '}' {
			// The whole object is here: nothing may follow it.
			if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
				return "", false
			}
			return memberAnswer(value, found)
		}
		if tok.String() != name {
			if err := dec.SkipValue(); err != nil {
				return memberAnswer(value, found && cutShort(err))
			}
			continue
		}
		v, err := dec.ReadToken()
		if err != nil || v.Kind() != '"' {
			return "", false
		}
		value, found = v.String(), true
	}
}

// memberAnswer reports value only when ok, so a caller never holds a value it was
// told not to trust.
func memberAnswer(value string, ok bool) (string, bool) {
	if !ok {
		return "", false
	}
	return value, true
}

// cutShort reports whether err is the end of prefix rather than bytes that
// are not JSON.
func cutShort(err error) bool {
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}
