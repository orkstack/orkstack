package artifacts

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/orkstack/orkstack/internal/stablejson"
)

// ModeRecordKey holds the highest authentication mode the deployment runs.
// It is a plain object that needs no key to read, because the engine it
// must stop is the one started from an old or mistyped configuration
// (docs/AUTHENTICATION.md, "The mode record").
const ModeRecordKey = IdentityPrefix + "/mode.json"

// ModeRecordFormat is the only mode record format this build reads or
// writes.
const ModeRecordFormat = 1

// The authentication modes, lowest first.
const (
	AuthModeAsserted = "asserted"
	AuthModeObserve  = "observe"
	AuthModeEnforce  = "enforce"
)

// AuthModeRank orders the modes; 0 for one this build does not know.
func AuthModeRank(mode string) int {
	switch mode {
	case AuthModeAsserted:
		return 1
	case AuthModeObserve:
		return 2
	case AuthModeEnforce:
		return 3
	}
	return 0
}

// ErrModeRecordUnreadable is a mode record that does not decode, or names a
// mode or a format this build does not know. It is never read as "no
// record": an engine refuses to start over it.
var ErrModeRecordUnreadable = errors.New("mode record unreadable")

// maxModeRecordBytes bounds the record; it is a few hundred bytes.
const maxModeRecordBytes = 64 << 10

// ModeRecord is the mode record.
type ModeRecord struct {
	FormatVersion int    `json:"format_version"`
	Mode          string `json:"mode"`
	// RaisedAt is when the deployment was first raised to Mode.
	RaisedAt time.Time `json:"raised_at"`
	// LeftEnforceAt is when the deployment last left enforce; zero while it
	// enforces, or when it never did. Lowering to asserted waits one
	// idempotency key's life from it.
	LeftEnforceAt time.Time `json:"left_enforce_at,omitzero"`
	// UpdatedAt and UpdatedBy say who wrote the record last: an engine's
	// boot ("engine <host>"), LowerAuthMode's principal, or
	// `ork --set-mode-record`.
	UpdatedAt time.Time `json:"updated_at"`
	UpdatedBy string    `json:"updated_by,omitzero"`
	// Reason is the reason a lowering gave.
	Reason string `json:"reason,omitzero"`
	// OrkerAttestation is the Orker attestation the deployment was raised
	// to, with each attested pool's subjects; absent means off, and a
	// record without it is exactly a record of a release before it
	// (e63-design.md §5).
	OrkerAttestation *OrkerAttestationMember `json:"orker_attestation,omitzero"`
}

// The Orker attestation rungs a member records. Off is no member.
const (
	OrkerAttestationObserve = "observe"
	OrkerAttestationEnforce = "enforce"
)

// OrkerAttestationRank orders the rungs, off lowest; 0 for one this build
// does not know.
func OrkerAttestationRank(rung string) int {
	switch rung {
	case "off":
		return 1
	case OrkerAttestationObserve:
		return 2
	case OrkerAttestationEnforce:
		return 3
	}
	return 0
}

// OrkerAttestationMember is the mode record's Orker attestation: the rung,
// and for each pool an auth.orkers attested: entry names, the subjects that
// entry compiles to, in full, so a replica can grant at most what the
// record grants.
type OrkerAttestationMember struct {
	Rung  string                       `json:"rung"`
	Pools map[string][]AttestedSubject `json:"pools"`
	// Digest is the ConfigDigest of the member as an engine compiles it
	// from its own configuration, which each engine says on the presence
	// channel as attest=<digest>.
	Digest   string    `json:"digest"`
	RaisedAt time.Time `json:"raised_at"`
}

// AttestedSubject is one subject an attested pool admits, with what its
// tokens must hold.
type AttestedSubject struct {
	// Kind is the attestor: kubernetes or spiffe.
	Kind    string `json:"kind"`
	Subject string `json:"subject"`
	// Issuer and Audience are the attesting issuer's.
	Issuer   string `json:"issuer"`
	Audience string `json:"audience"`
	// PodNamespaces is a kubernetes issuer's pod_namespaces.
	PodNamespaces []string `json:"pod_namespaces,omitzero"`
	// MaxLifetime bounds a token's exp − iat, as a Go duration.
	MaxLifetime string `json:"max_lifetime"`
}

// maxAttestedLifetime is the longest life an attesting issuer's token may
// have, authn.MaxAttestingLifetime.
const maxAttestedLifetime = time.Hour

var (
	memberDigestPattern = regexp.MustCompile(`^[0-9a-f]{16}$`)
	podNamespacePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
)

// validate refuses a member this build cannot read in full.
func (m *OrkerAttestationMember) validate() error {
	if m.Rung != OrkerAttestationObserve && m.Rung != OrkerAttestationEnforce {
		return fmt.Errorf("orker_attestation rung %q is not observe or enforce", m.Rung)
	}
	if len(m.Pools) == 0 {
		return errors.New("orker_attestation names no pool")
	}
	if !memberDigestPattern.MatchString(m.Digest) {
		return fmt.Errorf("orker_attestation digest %q is not 16 lowercase hex digits", m.Digest)
	}
	if m.RaisedAt.IsZero() {
		return errors.New("orker_attestation has no raised_at")
	}
	for pool, subjects := range m.Pools {
		if err := validPoolName("orker_attestation pool", pool); err != nil {
			return err
		}
		if len(subjects) == 0 {
			return fmt.Errorf("orker_attestation pool %q lists no subject", pool)
		}
		for _, s := range subjects {
			if err := s.validate(); err != nil {
				return fmt.Errorf("orker_attestation pool %q: %w", pool, err)
			}
		}
	}
	return nil
}

func (s AttestedSubject) validate() error {
	switch s.Kind {
	case "kubernetes":
		if len(s.PodNamespaces) == 0 {
			return fmt.Errorf("a kubernetes subject %q lists no pod namespace", s.Subject)
		}
		for _, ns := range s.PodNamespaces {
			if !podNamespacePattern.MatchString(ns) {
				return fmt.Errorf("subject %q lists %q, which is not a Kubernetes namespace", s.Subject, ns)
			}
		}
	case "spiffe":
		if len(s.PodNamespaces) > 0 {
			return fmt.Errorf("a spiffe subject %q lists pod namespaces", s.Subject)
		}
	default:
		return fmt.Errorf("subject %q has kind %q, not kubernetes or spiffe", s.Subject, s.Kind)
	}
	if s.Subject == "" || s.Issuer == "" || s.Audience == "" {
		return errors.New("a subject needs its subject, issuer and audience")
	}
	life, err := time.ParseDuration(s.MaxLifetime)
	if err != nil || life <= 0 || life > maxAttestedLifetime {
		return fmt.Errorf("subject %q has max_lifetime %q, not a duration above zero and at most %s", s.Subject, s.MaxLifetime, maxAttestedLifetime)
	}
	return nil
}

// EncodeModeRecord renders the record's bytes.
func EncodeModeRecord(r ModeRecord) ([]byte, error) {
	r.FormatVersion = ModeRecordFormat
	if AuthModeRank(r.Mode) == 0 {
		return nil, fmt.Errorf("artifacts: encode mode record: mode %q is not asserted, observe or enforce", r.Mode)
	}
	if r.OrkerAttestation != nil {
		if err := r.OrkerAttestation.validate(); err != nil {
			return nil, fmt.Errorf("artifacts: encode mode record: %w", err)
		}
	}
	body, err := stablejson.MarshalIndent(r, "  ")
	if err != nil {
		return nil, fmt.Errorf("artifacts: encode mode record: %w", err)
	}
	if len(body) >= maxModeRecordBytes {
		return nil, fmt.Errorf("artifacts: encode mode record: %d bytes is over the record's %d-byte bound", len(body), maxModeRecordBytes)
	}
	return append(body, '\n'), nil
}

// DecodeModeRecord reads the record's bytes. Anything it does not know is
// ErrModeRecordUnreadable, never "no record".
func DecodeModeRecord(body []byte) (ModeRecord, error) {
	if len(body) > maxModeRecordBytes {
		return ModeRecord{}, fmt.Errorf("%w: %d bytes", ErrModeRecordUnreadable, len(body))
	}
	var r ModeRecord
	if err := json.Unmarshal(body, &r, json.RejectUnknownMembers(true)); err != nil {
		return ModeRecord{}, fmt.Errorf("%w: %w", ErrModeRecordUnreadable, err)
	}
	if r.FormatVersion != ModeRecordFormat {
		return ModeRecord{}, fmt.Errorf("%w: format_version %d is not one this release reads (%d)", ErrModeRecordUnreadable, r.FormatVersion, ModeRecordFormat)
	}
	if AuthModeRank(r.Mode) == 0 {
		return ModeRecord{}, fmt.Errorf("%w: mode %q is not one this release knows", ErrModeRecordUnreadable, r.Mode)
	}
	if r.OrkerAttestation != nil {
		if err := r.OrkerAttestation.validate(); err != nil {
			return ModeRecord{}, fmt.Errorf("%w: %w", ErrModeRecordUnreadable, err)
		}
	}
	return r, nil
}

// ModeStore reads and writes the mode record by compare-and-swap.
type ModeStore struct {
	blobs blobCAS
}

// NewS3ModeStore opens the mode record in the deployment's bucket.
func NewS3ModeStore(ctx context.Context, cfg Config) (*ModeStore, error) {
	client, bucket, err := newS3Client(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &ModeStore{blobs: &s3CAS{client: client, bucket: bucket}}, nil
}

// NewModeStoreOn is a mode store over a MemoryCAS, for tests.
func NewModeStoreOn(m *MemoryCAS) *ModeStore { return &ModeStore{blobs: m} }

// Location is where the record lives.
func (s *ModeStore) Location() string { return s.blobs.location(ModeRecordKey) }

// Get reads the record and its etag. No record is ErrNotFound; one that
// does not decode is ErrModeRecordUnreadable, with the etag of the bytes
// read, so a forced overwrite can still be conditional.
func (s *ModeStore) Get(ctx context.Context) (ModeRecord, string, error) {
	body, etag, _, err := s.blobs.get(ctx, ModeRecordKey, "")
	if err != nil {
		return ModeRecord{}, "", fmt.Errorf("artifacts: get mode record %q: %w", s.Location(), err)
	}
	r, err := DecodeModeRecord(body)
	if err != nil {
		return ModeRecord{}, etag, fmt.Errorf("artifacts: get mode record %q: %w", s.Location(), err)
	}
	return r, etag, nil
}

// Put writes the record under cond: IfAbsent for the first, IfMatch the
// etag a read returned otherwise. A refused condition is
// ErrPreconditionFailed: the caller reads again.
func (s *ModeStore) Put(ctx context.Context, r ModeRecord, cond PutConditions) (string, error) {
	body, err := EncodeModeRecord(r)
	if err != nil {
		return "", err
	}
	etag, err := s.blobs.put(ctx, ModeRecordKey, body, cond)
	if err != nil {
		return "", fmt.Errorf("artifacts: put mode record %q: %w", s.Location(), err)
	}
	return etag, nil
}
