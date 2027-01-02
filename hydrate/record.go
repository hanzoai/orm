package hydrate

// A record is one ZAP message. Its root object holds its own length, so a
// reader skips slots a newer writer added and reads as zero the slots an older
// one did not write:
//
//	 0 u32 root length      36 u8  has updated time
//	 4 u8  tier             40 id
//	 8 u64 version          48 org
//	16 u64 fence            56 fields
//	24 i64 updated seconds  64 blob refs
//	32 u32 updated nanos
//
// fields and blob refs are maps of tagged values with keys in ascending order,
// so equal records encode to equal bytes.

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"lux.network/zap"
)

// MaxRecordSize bounds an encoded record.
const MaxRecordSize = 16 << 20

const (
	recordType  = 0x52 // ZAP message type, in the high byte of the header flags
	recordRoot  = 72
	recordDepth = 32
)

// ErrRecord is a record that cannot be encoded or decoded.
var ErrRecord = errors.New("hydrate: invalid record")

// Value tags. A tag keeps its meaning for ever; a new type takes a new one.
const (
	tagNil byte = iota
	tagFalse
	tagTrue
	tagInt
	tagInt64
	tagUint64
	tagFloat64
	tagString
	tagBytes
	tagStrings
	tagList
	tagMap
	tagBools
	tagInts
	tagSet
	tagTexts
	tagTime
)

// Encode returns rec as a ZAP message. Blobs are not part of it.
func Encode(rec Record) ([]byte, error) {
	var fields, refs []byte
	var err error
	if len(rec.Fields) > 0 {
		if fields, err = appendMap(nil, rec.Fields, 0, appendValue); err != nil {
			return nil, err
		}
	}
	if len(rec.BlobRefs) > 0 {
		refs, _ = appendMap(nil, rec.BlobRefs, 0, appendText)
	}
	size := recordRoot + len(rec.ID) + len(rec.Org) + len(fields) + len(refs)
	if size > MaxRecordSize-zap.HeaderSize {
		return nil, fmt.Errorf("%w: larger than %d bytes", ErrRecord, MaxRecordSize)
	}
	b := zap.NewBuilder(zap.HeaderSize + size)
	o := b.StartObject(recordRoot)
	o.SetUint32(0, recordRoot)
	o.SetUint8(4, uint8(rec.Tier))
	o.SetUint64(8, rec.Version)
	o.SetUint64(16, rec.Fence)
	if !rec.UpdatedAt.IsZero() {
		o.SetInt64(24, rec.UpdatedAt.Unix())
		o.SetUint32(32, uint32(rec.UpdatedAt.Nanosecond()))
		o.SetUint8(36, 1)
	}
	o.SetText(40, rec.ID)
	o.SetText(48, rec.Org)
	o.SetBytes(56, fields)
	o.SetBytes(64, refs)
	o.FinishAsRoot()
	return b.FinishWithFlags(recordType << 8), nil
}

// Decode reads a message Encode wrote. The record shares no memory with raw.
func Decode(raw []byte) (Record, error) {
	var rec Record
	if len(raw) > MaxRecordSize {
		return rec, fmt.Errorf("%w: larger than %d bytes", ErrRecord, MaxRecordSize)
	}
	msg, err := zap.Parse(raw)
	if err != nil {
		return rec, fmt.Errorf("%w: %w", ErrRecord, err)
	}
	if msg.Size() != len(raw) || msg.Flags() != recordType<<8 {
		return rec, fmt.Errorf("%w: not a record message", ErrRecord)
	}
	root := uint64(binary.LittleEndian.Uint32(raw[8:]))
	if root < zap.HeaderSize || root+4 > uint64(len(raw)) {
		return rec, fmt.Errorf("%w: root outside the message", ErrRecord)
	}
	size := uint64(binary.LittleEndian.Uint32(raw[root:]))
	if size < 4 || root+size > uint64(len(raw)) {
		return rec, fmt.Errorf("%w: root length", ErrRecord)
	}
	// fixed is the root padded with zeros to the length this reader knows.
	var fixed [recordRoot]byte
	copy(fixed[:], raw[root:root+size])

	// tail is the bytes a slot points at, which lie after the root.
	tail := func(off uint64) []byte {
		rel := uint64(binary.LittleEndian.Uint32(fixed[off:]))
		n := uint64(binary.LittleEndian.Uint32(fixed[off+4:]))
		if rel == 0 && n == 0 {
			return nil
		}
		start := root + off + rel
		if off+8 > size || start < root+size || start+n > uint64(len(raw)) {
			err = fmt.Errorf("%w: slot %d outside the message", ErrRecord, off)
			return nil
		}
		return raw[start : start+n]
	}
	id, org, fields, refs := tail(40), tail(48), tail(56), tail(64)
	if err != nil {
		return rec, err
	}

	if Tier(fixed[4]) > TierS3 || fixed[36] > 1 {
		return rec, fmt.Errorf("%w: unknown tier or time flag", ErrRecord)
	}
	rec.ID, rec.Org, rec.Tier = string(id), string(org), Tier(fixed[4])
	rec.Version = binary.LittleEndian.Uint64(fixed[8:])
	rec.Fence = binary.LittleEndian.Uint64(fixed[16:])
	if fixed[36] == 1 {
		nanos := binary.LittleEndian.Uint32(fixed[32:])
		if nanos >= 1e9 {
			return Record{}, fmt.Errorf("%w: nanoseconds", ErrRecord)
		}
		rec.UpdatedAt = time.Unix(int64(binary.LittleEndian.Uint64(fixed[24:])), int64(nanos)).UTC()
	}
	if len(fields) > 0 {
		r := reader{buf: fields}
		rec.Fields = readMap(&r, 0, (*reader).value)
		if !r.done() {
			return Record{}, fmt.Errorf("%w: fields", ErrRecord)
		}
	}
	if len(refs) > 0 {
		r := reader{buf: refs}
		rec.BlobRefs = readMap(&r, 0, (*reader).textValue)
		if !r.done() {
			return Record{}, fmt.Errorf("%w: blob refs", ErrRecord)
		}
	}
	return rec, nil
}

func appendString[S ~string | ~[]byte](dst []byte, s S) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

// appendMap writes the count, then each key and value in key order.
func appendMap[V any](dst []byte, m map[string]V, depth int, value func([]byte, V, int) ([]byte, error)) ([]byte, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	dst = binary.AppendUvarint(dst, uint64(len(keys)))
	var err error
	for _, k := range keys {
		if dst, err = value(appendString(dst, k), m[k], depth+1); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func appendText(dst []byte, s string, _ int) ([]byte, error) { return appendString(dst, s), nil }
func appendInt(dst []byte, n int64, _ int) ([]byte, error) {
	return binary.AppendVarint(dst, n), nil
}
func appendNone(dst []byte, _ struct{}, _ int) ([]byte, error) { return dst, nil }
func appendBool(dst []byte, v bool, _ int) ([]byte, error) {
	if v {
		return append(dst, 1), nil
	}
	return append(dst, 0), nil
}

func appendValue(dst []byte, v any, depth int) ([]byte, error) {
	if depth > recordDepth || len(dst) > MaxRecordSize {
		return nil, fmt.Errorf("%w: too deep or too large", ErrRecord)
	}
	signed := func(tag byte, n int64) ([]byte, error) {
		return binary.AppendVarint(append(dst, tag), n), nil
	}
	unsigned := func(n uint64) ([]byte, error) {
		return binary.AppendUvarint(append(dst, tagUint64), n), nil
	}
	float := func(f float64) ([]byte, error) {
		return binary.LittleEndian.AppendUint64(append(dst, tagFloat64), math.Float64bits(f)), nil
	}
	switch x := v.(type) {
	case nil:
		return append(dst, tagNil), nil
	case bool:
		if x {
			return append(dst, tagTrue), nil
		}
		return append(dst, tagFalse), nil
	case int:
		return signed(tagInt, int64(x))
	case int8:
		return signed(tagInt64, int64(x))
	case int16:
		return signed(tagInt64, int64(x))
	case int32:
		return signed(tagInt64, int64(x))
	case int64:
		return signed(tagInt64, x)
	case uint:
		return unsigned(uint64(x))
	case uint8:
		return unsigned(uint64(x))
	case uint16:
		return unsigned(uint64(x))
	case uint32:
		return unsigned(uint64(x))
	case uint64:
		return unsigned(x)
	case float32:
		return float(float64(x))
	case float64:
		return float(x)
	case string:
		return appendString(append(dst, tagString), x), nil
	case []byte:
		return appendString(append(dst, tagBytes), x), nil
	case []string:
		dst = binary.AppendUvarint(append(dst, tagStrings), uint64(len(x)))
		for _, s := range x {
			dst = appendString(dst, s)
		}
		return dst, nil
	case []any:
		dst = binary.AppendUvarint(append(dst, tagList), uint64(len(x)))
		var err error
		for _, e := range x {
			if dst, err = appendValue(dst, e, depth+1); err != nil {
				return nil, err
			}
		}
		return dst, nil
	case map[string]any:
		return appendMap(append(dst, tagMap), x, depth, appendValue)
	case map[string]bool:
		return appendMap(append(dst, tagBools), x, depth, appendBool)
	case map[string]int64:
		return appendMap(append(dst, tagInts), x, depth, appendInt)
	case map[string]int:
		wide := make(map[string]int64, len(x))
		for k, n := range x {
			wide[k] = int64(n)
		}
		return appendMap(append(dst, tagInts), wide, depth, appendInt)
	case map[string]struct{}:
		return appendMap(append(dst, tagSet), x, depth, appendNone)
	case map[string]string:
		return appendMap(append(dst, tagTexts), x, depth, appendText)
	case time.Time:
		dst = binary.AppendVarint(append(dst, tagTime), x.Unix())
		return binary.AppendUvarint(dst, uint64(x.Nanosecond())), nil
	default:
		return nil, fmt.Errorf("%w: field of type %T", ErrRecord, v)
	}
}

// reader walks an encoded map. The first fault is kept and every read after it
// returns zero.
type reader struct {
	buf []byte
	bad bool
}

func (r *reader) done() bool { return !r.bad && len(r.buf) == 0 }

func (r *reader) fail() {
	r.bad, r.buf = true, nil
}

func (r *reader) take(n uint64) []byte {
	if n > uint64(len(r.buf)) {
		r.fail()
		return nil
	}
	out := r.buf[:n]
	r.buf = r.buf[n:]
	return out
}

func (r *reader) byte() byte {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *reader) uint() uint64 {
	v, n := binary.Uvarint(r.buf)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.buf = r.buf[n:]
	return v
}

func (r *reader) int() int64 {
	v, n := binary.Varint(r.buf)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.buf = r.buf[n:]
	return v
}

// count is a number of elements, each at least one byte long.
func (r *reader) count() int {
	n := r.uint()
	if n > uint64(len(r.buf)) {
		r.fail()
		return 0
	}
	return int(n)
}

func (r *reader) text() string { return string(r.take(r.uint())) }

func (r *reader) textValue(int) string { return r.text() }
func (r *reader) intValue(int) int64   { return r.int() }
func (r *reader) noValue(int) struct{} { return struct{}{} }
func (r *reader) boolValue(int) bool {
	b := r.byte()
	if b > 1 {
		r.fail()
	}
	return b == 1
}

// readMap refuses keys that are not in ascending order, which also refuses a
// key that is there twice.
func readMap[V any](r *reader, depth int, value func(*reader, int) V) map[string]V {
	n := r.count()
	m := make(map[string]V, min(n, 64))
	prev := ""
	for i := 0; i < n && !r.bad; i++ {
		k := r.text()
		if i > 0 && k <= prev {
			r.fail()
			break
		}
		m[k], prev = value(r, depth+1), k
	}
	return m
}

func (r *reader) value(depth int) any {
	if depth > recordDepth {
		r.fail()
		return nil
	}
	switch tag := r.byte(); tag {
	case tagNil:
		return nil
	case tagFalse:
		return false
	case tagTrue:
		return true
	case tagInt:
		return int(r.int())
	case tagInt64:
		return r.int()
	case tagUint64:
		return r.uint()
	case tagFloat64:
		if b := r.take(8); b != nil {
			return math.Float64frombits(binary.LittleEndian.Uint64(b))
		}
		return nil
	case tagString:
		return r.text()
	case tagBytes:
		return append([]byte{}, r.take(r.uint())...)
	case tagStrings:
		n := r.count()
		out := make([]string, 0, min(n, 64))
		for i := 0; i < n && !r.bad; i++ {
			out = append(out, r.text())
		}
		return out
	case tagList:
		n := r.count()
		out := make([]any, 0, min(n, 64))
		for i := 0; i < n && !r.bad; i++ {
			out = append(out, r.value(depth+1))
		}
		return out
	case tagMap:
		return readMap(r, depth, (*reader).value)
	case tagBools:
		return readMap(r, depth, (*reader).boolValue)
	case tagInts:
		return readMap(r, depth, (*reader).intValue)
	case tagSet:
		return readMap(r, depth, (*reader).noValue)
	case tagTexts:
		return readMap(r, depth, (*reader).textValue)
	case tagTime:
		sec, nanos := r.int(), r.uint()
		if nanos >= 1e9 {
			r.fail()
			return nil
		}
		return time.Unix(sec, int64(nanos)).UTC()
	default:
		r.fail()
		return nil
	}
}
