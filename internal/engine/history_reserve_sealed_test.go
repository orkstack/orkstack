package engine

import (
	"reflect"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/payloadcrypt"
)

// A sealed run's reserve (payload-encryption.md section 3) grows every byte
// figure by MaxOverhead for each payload the figure covers, and no count: a
// byte figure added to HistoryReserve without a row in sealedPayloads fails.
func TestHistoryReserve_SealedGrowsEveryByteFigure(t *testing.T) {
	plain := DefaultHistoryReserve
	sealed := plain.Sealed()
	pv, sv := reflect.ValueOf(plain), reflect.ValueOf(sealed)
	for i := range pv.NumField() {
		name := pv.Type().Field(i).Name
		got, was := sv.Field(i).Int(), pv.Field(i).Int()
		if !strings.Contains(name, "Bytes") {
			if got != was {
				t.Errorf("%s = %d, want the count unchanged (%d)", name, got, was)
			}
			continue
		}
		payloads, ok := sealedPayloads[name]
		if !ok || payloads < 1 {
			t.Errorf("%s has no row of payloads it covers", name)
			continue
		}
		if want := was + payloads*payloadcrypt.MaxOverhead; got != want {
			t.Errorf("%s = %d, want %d (%d payloads)", name, got, want, payloads)
		}
	}
	if len(sealedPayloads) != countBytesFields(pv.Type()) {
		t.Errorf("sealedPayloads names %d figures, HistoryReserve has %d", len(sealedPayloads), countBytesFields(pv.Type()))
	}
}

func countBytesFields(typ reflect.Type) int {
	n := 0
	for i := range typ.NumField() {
		if strings.Contains(typ.Field(i).Name, "Bytes") {
			n++
		}
	}
	return n
}
