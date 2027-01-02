package hydrate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"lux.network/zap"
)

func sample() Record {
	return Record{
		ID:      "actor-1",
		Org:     "hanzo",
		Version: 7,
		Fence:   3,
		Tier:    TierSQL,
		Fields: map[string]any{
			"nil": nil, "yes": true, "no": false,
			"int": -5, "int64": int64(math.MinInt64), "uint64": uint64(math.MaxUint64),
			"float": 1.5, "text": "Ada", "bytes": []byte{0, 1},
			"strings": []string{"b", "a"}, "list": []any{"a", 1},
			"map": map[string]any{"in": map[string]any{"n": 1}},
			"set": map[string]struct{}{"x": {}}, "bools": map[string]bool{"x": true},
			"ints": map[string]int64{"e1": 100}, "texts": map[string]string{"k": "v"},
			"time": time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC),
		},
		BlobRefs:  map[string]string{"avatar": "abc"},
		UpdatedAt: time.Date(2026, 6, 1, 12, 0, 0, 5, time.UTC),
	}
}

func TestRecordRoundTrip(t *testing.T) {
	for _, rec := range []Record{{}, sample()} {
		raw, err := Encode(rec)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, rec) {
			t.Fatalf("got %#v, want %#v", got, rec)
		}
	}
}

func TestRecordEncodingIsDeterministic(t *testing.T) {
	first, err := Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	for range 50 {
		again, err := Encode(sample())
		if err != nil || !bytes.Equal(first, again) {
			t.Fatalf("encodings differ: %v", err)
		}
	}
}

func TestRecordRefuses(t *testing.T) {
	type custom struct{}
	loop := map[string]any{}
	loop["self"] = loop
	for name, fields := range map[string]map[string]any{
		"unknown type": {"x": custom{}},
		"cycle":        loop,
		"too large":    {"x": make([]byte, MaxRecordSize)},
	} {
		if _, err := Encode(Record{Fields: fields}); !errors.Is(err, ErrRecord) {
			t.Errorf("encode %s: %v", name, err)
		}
	}

	good, err := Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	bad := map[string][]byte{
		"empty":         nil,
		"text":          []byte(`{"id":"actor-1"}`),
		"truncated":     good[:len(good)-1],
		"trailing":      append(bytes.Clone(good), 0),
		"too large":     make([]byte, MaxRecordSize+1),
		"message type":  bytes.Clone(good),
		"tier":          bytes.Clone(good),
		"slot":          bytes.Clone(good),
		"unknown value": bytes.Replace(good, []byte{3, 'y', 'e', 's', tagTrue}, []byte{3, 'y', 'e', 's', 200}, 1),
	}
	bad["message type"][7] = 0x82
	bad["tier"][zap.HeaderSize+4] = 99
	binary.LittleEndian.PutUint32(bad["slot"][zap.HeaderSize+56:], math.MaxUint32)
	for name, raw := range bad {
		if _, err := Decode(raw); !errors.Is(err, ErrRecord) {
			t.Errorf("decode %s: %v", name, err)
		}
	}
}

// A writer that added a slot, and one that had not yet written the last ones,
// are both read.
func TestRecordSurvivesAddedAndRemovedSlots(t *testing.T) {
	message := func(size int) []byte {
		b := zap.NewBuilder(256)
		o := b.StartObject(size)
		o.SetUint32(0, uint32(size))
		o.SetUint64(8, 9)
		o.SetText(40, "a")
		if size > recordRoot {
			o.SetText(recordRoot, "added later")
		}
		o.FinishAsRoot()
		return b.FinishWithFlags(recordType << 8)
	}
	for _, size := range []int{48, recordRoot + 8} {
		got, err := Decode(message(size))
		if err != nil {
			t.Fatalf("root of %d: %v", size, err)
		}
		if got.ID != "a" || got.Version != 9 || got.Org != "" || got.Fields != nil {
			t.Fatalf("root of %d: %+v", size, got)
		}
	}
}

// Decode never panics, and what it accepts encodes to one stable form.
func FuzzRecordDecode(f *testing.F) {
	for _, rec := range []Record{{}, sample()} {
		raw, err := Encode(rec)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		rec, err := Decode(raw)
		if err != nil {
			return
		}
		once, err := Encode(rec)
		if err != nil {
			t.Fatalf("decoded record does not encode: %v", err)
		}
		back, err := Decode(once)
		if err != nil {
			t.Fatalf("encoded record does not decode: %v", err)
		}
		twice, err := Encode(back)
		if err != nil || !bytes.Equal(once, twice) {
			t.Fatalf("encoding is not stable: %v", err)
		}
	})
}
