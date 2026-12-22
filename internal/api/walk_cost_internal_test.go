package api

import (
	"bytes"
	"compress/gzip"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/enumname"
)

// RequestWalkCostK is the absolute ceiling on heap bytes allocated by one
// request's decode, in multiples of the decompressed body's bytes. It is a
// budget's reference bound and changes only with the user's approval.
const RequestWalkCostK = 32

// walkCostNoRegression is how much heap allocation one request may add over
// the walk before this release: 10%.
const walkCostNoRegression = 1.10

type walkCostShape struct {
	name             string
	body             []byte // the decompressed (or plain) body
	gzipBody         []byte // compressed body, when the shape arrives gzipped
	newTarget        func() proto.Message
	tolerantBaseline bool // baseline parses duplicate names as the check must
}

type walkCostSample struct {
	heapBytes   uint64
	heapObjects uint64
	allocs      float64
	cpu         time.Duration
	clock       string
	err         error
}

func heapAllocsSamples() []metrics.Sample {
	return []metrics.Sample{
		{Name: "/gc/heap/allocs:bytes"},
		{Name: "/gc/heap/allocs:objects"},
	}
}

func readHeap() (bytesAllocated, objectsAllocated uint64) {
	samples := heapAllocsSamples()
	metrics.Read(samples)
	return samples[0].Value.Uint64(), samples[1].Value.Uint64()
}

// oldUnmarshalJSON is the walk as it was before the reserved check: a strict
// duplicate-refusing parse and rewrite, then protojson on the result, or on
// the original bytes when the rewrite could not parse them.
func oldUnmarshalJSON(options protojson.UnmarshalOptions, data []byte, message proto.Message) error {
	if err := dsl.CheckJSONText(data); err != nil {
		return err
	}
	if rewritten, err := rewriteEnums(data, message.ProtoReflect().Descriptor(), enumname.Proto); err == nil {
		data = rewritten
	}
	return options.Unmarshal(data, message)
}

// tolerantOldUnmarshal is today's walk with only the decoder's duplicate-name
// refusal relaxed, for a shape that writes a key twice: today's strict walk
// stops at the second key before it builds a tree, while the reserved check
// must see every occurrence and so builds the whole tree. Holding a full tree
// to an early abort would say nothing about the check's cost; this baseline
// keeps the tree build and drops the check.
func tolerantOldUnmarshal(options protojson.UnmarshalOptions, data []byte, message proto.Message) error {
	if err := dsl.CheckJSONText(data); err != nil {
		return err
	}
	md := message.ProtoReflect().Descriptor()
	decoder := jsontext.NewDecoder(bytes.NewReader(data), jsontext.AllowDuplicateNames(true))
	duplicate := false
	node, err := decodeJSON(decoder, true, &duplicate)
	if err != nil {
		return err
	}
	if _, err := decoder.ReadToken(); !errors.Is(err, io.EOF) {
		return errors.New("decode json: data after the JSON value")
	}
	walker := jsonWalker{rename: enumname.Proto, checkReserved: false}
	if err := walker.message(node, md); err != nil {
		return err
	}
	if !duplicate {
		var buf bytes.Buffer
		buf.Grow(len(data))
		if err := encodeJSON(&buf, node); err != nil {
			return err
		}
		data = buf.Bytes()
	}
	return options.Unmarshal(data, message)
}

func inflateGzip(gz []byte, limit int) ([]byte, error) {
	d := &boundedGzip{limit: int64(limit) + 1}
	if err := d.Reset(bytes.NewReader(gz)); err != nil {
		return nil, err
	}
	defer d.Close()
	return io.ReadAll(d)
}

func measureWalkCost(t *testing.T, shape walkCostShape, decode func([]byte, proto.Message) error) walkCostSample {
	t.Helper()
	var sample walkCostSample
	run := func() {
		sample = walkCostSample{}
		body := shape.body
		if shape.gzipBody != nil {
			inflated, err := inflateGzip(shape.gzipBody, len(shape.body))
			if err != nil {
				sample.err = fmt.Errorf("inflate: %w", err)
				return
			}
			body = inflated
		}
		target := shape.newTarget()
		beforeBytes, beforeObjects := readHeap()
		startCPU, cpuOK := threadCPU()
		startWall := time.Now()
		err := decode(body, target)
		wall := time.Since(startWall)
		endCPU, endOK := threadCPU()
		afterBytes, afterObjects := readHeap()
		sample.heapBytes = afterBytes - beforeBytes
		sample.heapObjects = afterObjects - beforeObjects
		sample.err = err
		if cpuOK && endOK {
			sample.cpu, sample.clock = endCPU-startCPU, "thread CPU time"
		} else {
			sample.cpu, sample.clock = wall, "wall clock"
		}
	}
	sample.allocs = testing.AllocsPerRun(1, run)
	if shape.gzipBody != nil && sample.err != nil && strings.HasPrefix(sample.err.Error(), "inflate:") {
		t.Fatalf("%s: %v", shape.name, sample.err)
	}
	return sample
}

func zeroArrayBody(limit int) []byte {
	b := make([]byte, 0, limit)
	b = append(b, '[')
	n := (limit - 2) / 2
	for i := 0; i < n; i++ {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, '0')
	}
	b = append(b, ']')
	return append(b, bytes.Repeat([]byte(" "), limit-len(b))...)
}

func distinctKeysBody(limit int) []byte {
	b := make([]byte, 0, limit)
	b = append(b, '{')
	for i := 0; ; i++ {
		entry := `"` + "k" + strconv.Itoa(i) + `":0`
		add := len(entry)
		if i > 0 {
			add++
		}
		if len(b)+add+1 > limit {
			break
		}
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, entry...)
	}
	b = append(b, '}')
	return append(b, bytes.Repeat([]byte(" "), limit-len(b))...)
}

func duplicateKeyBody(limit int) []byte {
	b := make([]byte, 0, limit)
	b = append(b, '{')
	const entry = `"k":0`
	for {
		add := len(entry)
		if len(b) > 1 {
			add++
		}
		if len(b)+add+1 > limit {
			break
		}
		if len(b) > 1 {
			b = append(b, ',')
		}
		b = append(b, entry...)
	}
	b = append(b, '}')
	return append(b, bytes.Repeat([]byte(" "), limit-len(b))...)
}

func manyEnumStringsBody(limit int) []byte {
	b := make([]byte, 0, limit)
	b = append(b, `{"states":["OLD_MODE_KEEP"`...)
	const entry = `,"OLD_MODE_KEEP"`
	for len(b)+len(entry)+2 <= limit {
		b = append(b, entry...)
	}
	b = append(b, `]}`...)
	return append(b, bytes.Repeat([]byte(" "), limit-len(b))...)
}

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestAPI_RequestWalkCostAtTheReadLimit bounds what one request's decode may
// allocate at the read limit, in the five shapes the PROTO-BREAKING decision
// names. Every shape is measured against the walk before the reserved check
// (no more than 10% more heap) and against the absolute multiple
// RequestWalkCostK of the decompressed body's bytes. Heap bytes and object
// counts come from runtime/metrics, and the CPU time is the calling thread's.
func TestAPI_RequestWalkCostAtTheReadLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("scale test: every proof's unit gate runs it; make check and the short race gate skip it")
	}
	limit := int(DefaultRequestMaxBytes)
	zeros := zeroArrayBody(limit)
	if len(zeros) != limit {
		t.Fatalf("array of zeros is %d bytes, want the read limit %d", len(zeros), limit)
	}
	gz := gzipBytes(t, zeros)
	fixture := newReservedFixture(t)
	shapes := []walkCostShape{
		{
			name:      "gzip array of zeros",
			body:      zeros,
			gzipBody:  gz,
			newTarget: func() proto.Message { return &orkstackv1.Run{} },
		},
		{
			name:      "array of zeros",
			body:      zeros,
			newTarget: func() proto.Message { return &orkstackv1.Run{} },
		},
		{
			name:      "one object of distinct keys",
			body:      distinctKeysBody(limit),
			newTarget: func() proto.Message { return &orkstackv1.Run{} },
		},
		{
			name:             "one object of a key written many times",
			body:             duplicateKeyBody(limit),
			newTarget:        func() proto.Message { return &orkstackv1.Run{} },
			tolerantBaseline: true,
		},
		{
			name:      "many enum strings",
			body:      manyEnumStringsBody(limit),
			newTarget: func() proto.Message { return fixture.newMessage(fixture.root) },
		},
	}
	options := protojson.UnmarshalOptions{DiscardUnknown: true}
	decodeNew := func(data []byte, message proto.Message) error {
		return UnmarshalJSONOptions(options, data, message)
	}

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	for _, shape := range shapes {
		if len(shape.body) != limit {
			t.Fatalf("%s body is %d bytes, want the read limit %d", shape.name, len(shape.body), limit)
		}
		decodeOld := func(data []byte, message proto.Message) error {
			return oldUnmarshalJSON(options, data, message)
		}
		if shape.tolerantBaseline {
			decodeOld = func(data []byte, message proto.Message) error {
				return tolerantOldUnmarshal(options, data, message)
			}
		}
		old := measureWalkCost(t, shape, decodeOld)
		newSample := measureWalkCost(t, shape, decodeNew)
		ratio := float64(newSample.heapBytes) / float64(old.heapBytes)
		absolute := float64(newSample.heapBytes) / float64(len(shape.body))
		t.Logf("%s: body %d bytes (gzip %d bytes): old %d B/%d obj/%.0f alloc/%v, new %d B/%d obj/%.0f alloc/%v; ratio %.3f, absolute %.2f×",
			shape.name, len(shape.body), len(shape.gzipBody),
			old.heapBytes, old.heapObjects, old.allocs, old.cpu,
			newSample.heapBytes, newSample.heapObjects, newSample.allocs, newSample.cpu,
			ratio, absolute)
		if old.heapBytes == 0 {
			t.Fatalf("%s: baseline allocated 0 bytes", shape.name)
		}
		if float64(newSample.heapBytes) > walkCostNoRegression*float64(old.heapBytes) {
			t.Errorf("%s: new walk allocated %d bytes, more than %.0f%% over today's %d (ratio %.3f)",
				shape.name, newSample.heapBytes, (walkCostNoRegression-1)*100, old.heapBytes, ratio)
		}
		if newSample.heapBytes > uint64(RequestWalkCostK)*uint64(len(shape.body)) {
			t.Errorf("%s: new walk allocated %d bytes, over k=%d × %d decompressed bytes (%d)",
				shape.name, newSample.heapBytes, RequestWalkCostK, len(shape.body), uint64(RequestWalkCostK)*uint64(len(shape.body)))
		}
		if old.cpu > 0 && newSample.cpu > old.cpu*4+500*time.Millisecond {
			t.Errorf("%s: new walk took %v of %s, more than 4× today's %v plus 500ms", shape.name, newSample.cpu, newSample.clock, old.cpu)
		}
	}
}
