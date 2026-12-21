package api

import (
	"errors"
	"log/slog"

	"connectrpc.com/connect"
)

// redactedError carries a safe sentence to the caller and keeps the cause for
// classification. Connect sends only Error(); Unwrap keeps outageVerdict,
// classifyRefusal, StoreRefuses and errors.Is working exactly as before.
type redactedError struct {
	text  string
	cause error
}

func (e *redactedError) Error() string { return e.text }
func (e *redactedError) Unwrap() error { return e.cause }

// redacted replaces an error that may name a cluster, a store or a workflow
// id with the safe sentence "<subject>; <guidance>". The raw error is logged
// at Warn and kept only as the cause, never sent to a client. subject names
// the run where there is one, and the key otherwise.
func redacted(code connect.Code, subject, guidance string, err error) error {
	text := subject + "; " + guidance
	if err != nil {
		slog.Warn("an error is withheld from a reply", "subject", subject, "error", redactedCause(err))
	}
	return connect.NewError(code, &redactedError{text: text, cause: err})
}

// redactedCause is err's original cause where err is a redacted error, for a
// caller's own log: the reply stays the safe text, and the log keeps the
// deployment detail. Nested redactions unwind to the raw cause.
func redactedCause(err error) error {
	var r *redactedError
	if errors.As(err, &r) && r.cause != nil {
		return redactedCause(r.cause)
	}
	return err
}
