package engine

import (
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/orkstack/orkstack/internal/payloadcrypt"
)

// A listed run says it is encrypted when its memo carries its key, and not
// otherwise: the listing reads no history.
func TestListedRun_SaysItIsEncryptedFromItsMemo(t *testing.T) {
	r := newRunReader(&fakeReadClient{}, nil)
	for _, sealed := range []bool{true, false} {
		info := visibilityRecord(t, "ork-1", "deploy", "1", enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, readerEpoch)
		if sealed {
			info.GetMemo().GetFields()[payloadcrypt.MemoField] = &commonpb.Payload{Data: []byte("{}")}
		}
		if got := r.listedRun(info).GetPayloadEncrypted(); got != sealed {
			t.Errorf("sealed %v: payload_encrypted = %v", sealed, got)
		}
	}
}
