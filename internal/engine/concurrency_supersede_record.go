package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// ActivityRecordSupersede writes one audit record of a supersede, on the
// engine worker that runs the gate's workflow task (§6.4).
const ActivityRecordSupersede = "RecordSupersede"

// What a supersede's record says.
const (
	// SupersedeRecordApplied is written before the supersede is sent.
	SupersedeRecordApplied = "concurrency.supersede"
	// SupersedeRecordNotApplied: the superseded run was no longer known.
	SupersedeRecordNotApplied = "concurrency.supersede.not_applied"
)

// ConcurrencySupersedeRecord is one record of a supersede, as the gate
// hands it over.
type ConcurrencySupersedeRecord struct {
	Kind      string               `json:"kind"`
	Namespace string               `json:"namespace"`
	Key       string               `json:"key"`
	At        time.Time            `json:"at"`
	Supersede ConcurrencySupersede `json:"supersede"`
}

// RecordSupersede writes one record: its id is the supersede's and its
// kind's (gate, victim, seq_base, superseder, strategy) with the instant the
// gate first tried to deliver it, so a retry within one gate execution
// writes nothing new. A supersede a gate carries on undelivered across a
// continue-as-new is recorded again by the next execution.
func (a *GateActivities) RecordSupersede(ctx context.Context, r ConcurrencySupersedeRecord) error {
	if a.audit == nil {
		// Nothing to retry: the supersede goes on unrecorded.
		return temporal.NewNonRetryableApplicationError("record a concurrency supersede: this engine has no audit store", "NO_AUDIT_STORE", nil)
	}
	rec := supersedeAuditRecord(r)
	if a.auditVerified != nil && a.auditVerified() {
		rec.SchemaVersion = artifacts.AuditSchemaVersionVerified
	}
	err := a.audit.PutAuditRecord(ctx, rec)
	if errors.Is(err, artifacts.ErrAuditRecordExists) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("record a concurrency supersede: %w", err)
	}
	return nil
}

func supersedeAuditRecord(r ConcurrencySupersedeRecord) *orkstackv1.AuditRecord {
	s := r.Supersede
	sum := sha256.Sum256([]byte(strings.Join([]string{r.Kind, s.Gate, s.Run, strconv.FormatInt(s.SeqBase, 10), s.By, s.Strategy}, "\x00")))
	return &orkstackv1.AuditRecord{
		SchemaVersion: artifacts.AuditSchemaVersion,
		Id:            "aud-" + artifacts.RunStamp(r.At) + "-" + hex.EncodeToString(sum[:])[:16],
		At:            timestamppb.New(r.At),
		Action:        r.Kind,
		Namespace:     r.Namespace,
		Target:        s.Run,
		Succeeded:     r.Kind == SupersedeRecordApplied,
		Detail:        fmt.Sprintf("key=%q by=%s strategy=%s", r.Key, s.By, s.Strategy),
	}
}
