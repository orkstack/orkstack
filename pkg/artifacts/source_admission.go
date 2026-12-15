package artifacts

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/orkstack/orkstack/pkg/eventsources"
	"github.com/orkstack/orkstack/pkg/names"
)

// An event source's admission record (docs/TASK_IDENTITY.md, "An event
// source's instance"): one for each save of a source whose service spec
// declares an identity, a credential or a grant-backed secret, and one for
// each spec a build derives from such a save, written by the engine,
// create-only, where no Orker's credential writes. It is read for two
// decisions only: whether an instance's mint asks for what its save
// admitted, and whether that save is still allowed (AGENTS.md §7).

// The paths that build a source's spec, and so write its record.
const (
	SourceBuiltBySave           = "save"
	SourceBuiltByRestart        = "restart"
	SourceBuiltByHandover       = "handover"
	SourceBuiltByRebuildMissing = "rebuild-missing"
)

const (
	sourceAdmissionFormat = 1
	// MaxSourceAdmissionBytes bounds a record as read.
	MaxSourceAdmissionBytes = 256 << 10
	sourceAdmissionText     = 1024
)

// saveIDPattern is a save's id as a key may hold it: the id E90 mints for
// each CreateEventSource and UpdateEventSource.
var saveIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// ErrSourceAdmissionConflict is a record already there whose table, writer
// or writer binding differs from the one being written: the first stands.
var ErrSourceAdmissionConflict = errors.New("artifacts: another admission record of this source's spec and save is already written")

// ErrSourceAdmissionUnreadable is a record already there that this engine
// cannot read (a later format, or bytes not as a record is written): nothing
// was compared, so the write is neither success nor a conflict.
var ErrSourceAdmissionUnreadable = errors.New("artifacts: the admission record of this source's spec and save already there cannot be read")

// ErrSourceAdmissionInvalid is a record no path writes: refused before it is
// written, whatever the store.
var ErrSourceAdmissionInvalid = errors.New("artifacts: not an admission record a path writes")

// SourceAdmission is one record.
type SourceAdmission struct {
	V                 int    `json:"v"`
	Namespace         string `json:"namespace"`
	EventSource       string `json:"event_source"`
	EventSourceID     string `json:"event_source_id"`
	Pool              string `json:"pool"`
	Orkflow           string `json:"orkflow"`
	ServiceSpecSHA256 string `json:"service_spec_sha256"`
	Save              string `json:"save"`
	BuiltBy           string `json:"built_by"`
	// Restarter is, for a restart only, the verified principal who asked.
	Restarter string `json:"restarter,omitzero"`
	// WithdrawNow is true when the source, as this save leaves it,
	// withdraws at once; a derived spec carries its save's.
	WithdrawNow bool             `json:"withdraw_now,omitzero"`
	Table       []SourceAdmitted `json:"table"`
	// Writer is the principal who made the save; a derived spec's is its
	// save's writer.
	Writer        string              `json:"writer"`
	WriterBinding SourceWriterBinding `json:"writer_binding"`
	SubjectFormat string              `json:"subject_format"`
	TrustDomain   string              `json:"trust_domain,omitzero"`
	// AdmittedAt and Build say when and by which engine; the mint reads
	// neither, and a second writer's may differ.
	AdmittedAt time.Time `json:"admitted_at"`
	Build      string    `json:"build"`
}

// SourceAdmitted is one entry of a record's table: an identity, by its name
// and audience, or a credential or a secret with a grant, by its name, the
// grant, and the provider and principal the grant had at the save.
type SourceAdmitted struct {
	Name       string `json:"name"`
	Audience   string `json:"audience,omitzero"`
	TTLSeconds int64  `json:"ttl_seconds,omitzero"`
	Grant      string `json:"grant,omitzero"`
	Provider   string `json:"provider,omitzero"`
	Principal  string `json:"principal,omitzero"`
}

// SourceWriterBinding is the binding that granted the writer
// eventsource.write on the source at the save: its name, the one subject
// selector of it that matched, its role, and its scope with the scope id it
// was pinned to. No group membership and no claim value.
type SourceWriterBinding struct {
	Name     string `json:"name"`
	Selector string `json:"selector"`
	Role     string `json:"role"`
	Scope    string `json:"scope"`
	ScopeID  string `json:"scope_id,omitzero"`
}

// SourceAdmissionKey renders a record's key:
// metadata/identity/event-sources/{ns}/{event-source-id}/admission-{sha}-{save}.json.
func SourceAdmissionKey(namespace, sourceID, sha256Hex, save string) (string, error) {
	if err := validNamespaceName(namespace); err != nil {
		return "", fmt.Errorf("artifacts: source admission key: namespace: %w", errors.Join(ErrInvalidRecordKey, err))
	}
	switch {
	case !eventsources.ValidID(sourceID):
		return "", fmt.Errorf("artifacts: source admission key: %q is not an event source's id: %w", sourceID, ErrInvalidRecordKey)
	case !lowerHex64(sha256Hex):
		return "", fmt.Errorf("artifacts: source admission key: %q is not a SHA-256 in lowercase hex: %w", sha256Hex, ErrInvalidRecordKey)
	case !saveIDPattern.MatchString(save):
		return "", fmt.Errorf("artifacts: source admission key: %q is not a save's id: %w", save, ErrInvalidRecordKey)
	}
	return IdentityPrefix + "/event-sources/" + namespace + "/" + sourceID + "/admission-" + sha256Hex + "-" + save + ".json", nil
}

// checkSourceAdmission says why a is no record a path writes, or "".
func checkSourceAdmission(a SourceAdmission) string {
	switch {
	case !names.Is(a.EventSource):
		return "its event source is not a source's name"
	case names.CheckPool(a.Pool) != nil:
		return "its pool is not a pool"
	case !sourceText(a.Orkflow):
		return "it names no Orkflow"
	case !slices.Contains([]string{SourceBuiltBySave, SourceBuiltByRestart, SourceBuiltByHandover, SourceBuiltByRebuildMissing}, a.BuiltBy):
		return fmt.Sprintf("%q is no path that builds a spec", a.BuiltBy)
	case (a.Restarter != "") != (a.BuiltBy == SourceBuiltByRestart):
		return "a restarter is named by a restart and only by one"
	case !sourceText(a.Writer):
		return "it names no writer"
	case !sourceText(a.WriterBinding.Name) || !sourceText(a.WriterBinding.Selector) ||
		!sourceText(a.WriterBinding.Role) || !sourceText(a.WriterBinding.Scope):
		return "its writer's binding is not whole"
	case a.SubjectFormat != SubjectFormatOrk && a.SubjectFormat != SubjectFormatSPIFFE:
		return fmt.Sprintf("%q is no subject format", a.SubjectFormat)
	case a.SubjectFormat == SubjectFormatSPIFFE && a.TrustDomain == "":
		return "the spiffe subject format needs a trust domain"
	case a.AdmittedAt.IsZero() || !sourceText(a.Build):
		return "it does not say when or by which engine"
	}
	names := map[string]bool{}
	for _, e := range a.Table {
		identity, grant := e.Audience != "", e.Grant != ""
		switch {
		case !sourceText(e.Name):
			return "an entry has no name"
		case identity == grant:
			return fmt.Sprintf("entry %q is neither an identity nor a grant's, or both", e.Name)
		case grant && (!sourceText(e.Provider) || !sourceText(e.Principal)):
			return fmt.Sprintf("entry %q does not pin its grant's provider and principal", e.Name)
		case e.TTLSeconds < 0:
			return fmt.Sprintf("entry %q has a negative lifetime", e.Name)
		case names[e.Name]:
			return fmt.Sprintf("entry %q is listed twice", e.Name)
		}
		names[e.Name] = true
	}
	return ""
}

// CheckSourceAdmission says why a is no record a path writes, or "".
func CheckSourceAdmission(a SourceAdmission) string {
	if _, err := SourceAdmissionKey(a.Namespace, a.EventSourceID, a.ServiceSpecSHA256, a.Save); err != nil {
		return err.Error()
	}
	if why := checkSourceAdmission(a); why != "" {
		return why
	}
	if _, err := encodeSourceAdmission(a); err != nil {
		return err.Error()
	}
	return ""
}

func sourceText(s string) bool { return s != "" && len(s) <= sourceAdmissionText }

// encodeSourceAdmission is a's canonical bytes.
func encodeSourceAdmission(a SourceAdmission) ([]byte, error) {
	a.V = sourceAdmissionFormat
	a.AdmittedAt = a.AdmittedAt.UTC()
	raw, err := json.Marshal(a, json.Deterministic(true))
	if err != nil {
		return nil, fmt.Errorf("artifacts: encode source admission: %w", err)
	}
	if len(raw) > MaxSourceAdmissionBytes {
		return nil, fmt.Errorf("artifacts: source admission of %q is %d bytes, over %d", a.EventSource, len(raw), MaxSourceAdmissionBytes)
	}
	return raw, nil
}

func decodeSourceAdmission(raw []byte) (SourceAdmission, RecordAnswer, string) {
	if len(raw) > MaxSourceAdmissionBytes {
		return SourceAdmission{}, RecordInvalid, "too large"
	}
	version, bad := peekVersion(raw)
	switch {
	case bad != "":
		return SourceAdmission{}, RecordInvalid, bad
	case version > sourceAdmissionFormat:
		return SourceAdmission{}, RecordUnsupported, ""
	case version != sourceAdmissionFormat:
		return SourceAdmission{}, RecordInvalid, fmt.Sprintf("format %d is no format", version)
	}
	var a SourceAdmission
	if err := json.Unmarshal(raw, &a, json.RejectUnknownMembers(true)); err != nil {
		return SourceAdmission{}, RecordInvalid, "does not decode: " + err.Error()
	}
	if why := checkSourceAdmission(a); why != "" {
		return SourceAdmission{}, RecordInvalid, why
	}
	again, err := encodeSourceAdmission(a)
	if err != nil || !bytes.Equal(again, raw) {
		return SourceAdmission{}, RecordInvalid, "is not as a source's admission is written"
	}
	return a, RecordFound, ""
}

// sameAdmission is whether two records of one key admit the same: their
// table, writer and binding, and the source's pool, Orkflow and
// withdraw-now, whichever path wrote them, by which build and when. The
// subject's format and trust domain are pinned by the first record: a
// deployment that changed them since keeps that record's, which is the one
// answered, rather than refusing every later build of the save.
func sameAdmission(a, b SourceAdmission) bool {
	return slices.Equal(a.Table, b.Table) && a.Writer == b.Writer && a.WriterBinding == b.WriterBinding &&
		a.EventSource == b.EventSource && a.Pool == b.Pool && a.Orkflow == b.Orkflow && a.WithdrawNow == b.WithdrawNow
}

// WriteSourceAdmission writes a create-only and answers the record that
// stands under its key, and whether this call created it. A record already
// there that admits the same (sameAdmission) is success, not created, and
// is the record answered; one that admits something else is
// ErrSourceAdmissionConflict, and one that cannot be read is
// ErrSourceAdmissionUnreadable; the record there stands either way. A
// record no path writes is ErrSourceAdmissionInvalid. A store that does not
// answer is RECORD_STORE_UNANSWERED.
func (s *RecordStore) WriteSourceAdmission(ctx context.Context, a SourceAdmission) (SourceAdmission, bool, error) {
	if why := CheckSourceAdmission(a); why != "" {
		return SourceAdmission{}, false, fmt.Errorf("%w: source admission of %s/%s: %s", ErrSourceAdmissionInvalid, a.Namespace, a.EventSource, why)
	}
	key, _ := SourceAdmissionKey(a.Namespace, a.EventSourceID, a.ServiceSpecSHA256, a.Save)
	raw, _ := encodeSourceAdmission(a)
	err := s.createIn(ctx, key, raw)
	if err == nil {
		written, answer, reason := decodeSourceAdmission(raw)
		if answer != RecordFound {
			return SourceAdmission{}, true, fmt.Errorf("%w: written and then not read back (%s)", ErrSourceAdmissionInvalid, reason)
		}
		return written, true, nil
	}
	if !errors.Is(err, errBlobExists) {
		return SourceAdmission{}, false, err
	}
	there, found, err := s.getIn(ctx, key, MaxSourceAdmissionBytes+1)
	if err != nil {
		return SourceAdmission{}, false, err
	}
	if !found {
		// Created, then gone before it was read: an answer in flux.
		return SourceAdmission{}, false, &RecordStoreUnanswered{Class: UnansweredUnavailable, Err: fmt.Errorf("artifacts: source admission %s was there and then was not", key)}
	}
	existing, answer, reason := decodeSourceAdmission(there)
	if answer != RecordFound {
		return SourceAdmission{}, false, fmt.Errorf("%w (%s)", ErrSourceAdmissionUnreadable, orUnsupported(answer, reason))
	}
	if !sameAdmission(existing, a) {
		return SourceAdmission{}, false, ErrSourceAdmissionConflict
	}
	return existing, false, nil
}

func orUnsupported(answer RecordAnswer, reason string) string {
	if answer == RecordUnsupported {
		return "a later format"
	}
	return reason
}

// ReadSourceAdmission reads the record of a source's spec and save.
// RecordNone when the store said "no such key"; RecordInvalid when the
// bytes do not decode, are not canonical, or are another source's, spec's or
// save's; RecordUnsupported for a later format. A store that does not
// answer is RECORD_STORE_UNANSWERED.
func (s *RecordStore) ReadSourceAdmission(ctx context.Context, namespace, sourceID, sha256Hex, save string) (RecordRead[SourceAdmission], error) {
	key, err := SourceAdmissionKey(namespace, sourceID, sha256Hex, save)
	if err != nil {
		return RecordRead[SourceAdmission]{}, err
	}
	raw, _, found, err := s.reader.readObject(ctx, SlotRun, key, MaxSourceAdmissionBytes+1)
	if err != nil {
		return RecordRead[SourceAdmission]{}, err
	}
	if !found {
		return RecordRead[SourceAdmission]{Answer: RecordNone}, nil
	}
	a, answer, reason := decodeSourceAdmission(raw)
	switch answer {
	case RecordUnsupported:
		v, _ := peekVersion(raw)
		return RecordRead[SourceAdmission]{Answer: RecordUnsupported, Object: key, Version: v}, nil
	case RecordInvalid:
		return invalidRead[SourceAdmission](key, "%s", reason), nil
	}
	if a.Namespace != namespace || a.EventSourceID != sourceID || a.ServiceSpecSHA256 != sha256Hex || a.Save != save {
		return invalidRead[SourceAdmission](key, "is the record of another source, spec or save"), nil
	}
	return RecordRead[SourceAdmission]{Answer: RecordFound, Value: a}, nil
}
