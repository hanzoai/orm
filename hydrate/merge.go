package hydrate

import (
	"fmt"
	"sort"
	"time"
)

// Tier identifies the storage tier that produced or owns a record.
type Tier uint8

const (
	TierNone Tier = iota
	TierKV
	TierSQL
	TierDatastore
	TierS3
)

// String returns the canonical lowercase tier name.
func (t Tier) String() string {
	switch t {
	case TierKV:
		return "kv"
	case TierSQL:
		return "sql"
	case TierDatastore:
		return "datastore"
	case TierS3:
		return "s3"
	default:
		return "none"
	}
}

func tierPriority(t Tier) uint8 {
	switch t {
	case TierSQL:
		return 4
	case TierKV:
		return 3
	case TierDatastore:
		return 2
	case TierS3:
		return 1
	default:
		return 0
	}
}

// Shape selects the algebraic merge law and consistency rules for a record kind.
type Shape uint8

const (
	ShapeEvent Shape = iota
	ShapeBlob
	ShapeActor
	ShapeMember
	ShapeGrant
	ShapeConsent
	ShapeEntry
	ShapeRef
	ShapeFact
	ShapeRun
)

// String returns the canonical lowercase shape name.
func (s Shape) String() string {
	switch s {
	case ShapeEvent:
		return "event"
	case ShapeBlob:
		return "blob"
	case ShapeActor:
		return "actor"
	case ShapeMember:
		return "member"
	case ShapeGrant:
		return "grant"
	case ShapeConsent:
		return "consent"
	case ShapeEntry:
		return "entry"
	case ShapeRef:
		return "ref"
	case ShapeFact:
		return "fact"
	case ShapeRun:
		return "run"
	default:
		return "unknown"
	}
}

// IsACID reports whether SQL is strictly authoritative over Datastore for this shape.
func (s Shape) IsACID() bool {
	switch s {
	case ShapeConsent, ShapeGrant, ShapeRun, ShapeEntry:
		return true
	default:
		return false
	}
}

// RequiresDirectSQL reports whether reads must bypass KV and query SQL directly.
func (s Shape) RequiresDirectSQL() bool {
	return s == ShapeConsent
}

// Record is the allocation-light multi-tier entity representation hydrated across
// KV, SQL, Datastore, and S3.
type Record struct {
	ID        string            `json:"id"`
	Org       string            `json:"org,omitempty"`
	Version   uint64            `json:"version,omitempty"`
	Fence     uint64            `json:"fence,omitempty"`
	Tier      Tier              `json:"tier,omitempty"`
	Fields    map[string]any    `json:"fields,omitempty"`
	BlobRefs  map[string]string `json:"blob_refs,omitempty"`
	Blobs     map[string][]byte `json:"-"`
	UpdatedAt time.Time         `json:"updated_at,omitempty"`
}

// Clone returns a copy of r with cloned top-level maps and immutable blob slice headers.
func (r Record) Clone() Record {
	out := r
	if len(r.Fields) > 0 {
		out.Fields = make(map[string]any, len(r.Fields))
		for k, v := range r.Fields {
			out.Fields[k] = cloneFieldValue(v)
		}
	} else {
		out.Fields = nil
	}
	if len(r.BlobRefs) > 0 {
		out.BlobRefs = make(map[string]string, len(r.BlobRefs))
		for k, v := range r.BlobRefs {
			out.BlobRefs[k] = v
		}
	} else {
		out.BlobRefs = nil
	}
	if len(r.Blobs) > 0 {
		out.Blobs = make(map[string][]byte, len(r.Blobs))
		for k, v := range r.Blobs {
			out.Blobs[k] = v
		}
	} else {
		out.Blobs = nil
	}
	return out
}

func (r Record) isZero() bool {
	return r.ID == "" &&
		r.Org == "" &&
		r.Version == 0 &&
		r.Fence == 0 &&
		r.Tier == TierNone &&
		len(r.Fields) == 0 &&
		len(r.BlobRefs) == 0 &&
		len(r.Blobs) == 0 &&
		r.UpdatedAt.IsZero()
}

// MergeRecords combines base and overlay according to the algebraic law for shape.
//
// Merge laws:
//   - ShapeBlob, ShapeFact, ShapeEvent: commutative idempotent set union.
//   - ShapeEntry: additive unique-ID deduped sum with SQL overriding Datastore.
//   - ShapeActor, ShapeMember, ShapeGrant, ShapeConsent, ShapeRef, ShapeRun:
//     LWW by (Fence, Version, UpdatedAt). For ACID shapes (ShapeConsent,
//     ShapeGrant, ShapeRun, ShapeEntry), TierSQL strictly overrides TierDatastore
//     even when Datastore carries a noisy clock or higher timestamp.
func MergeRecords(shape Shape, base, overlay Record) Record {
	if base.isZero() {
		return overlay.Clone()
	}
	if overlay.isZero() {
		return base.Clone()
	}

	switch shape {
	case ShapeBlob, ShapeFact, ShapeEvent:
		return mergeSetUnion(base, overlay)
	case ShapeEntry:
		return mergeEntry(base, overlay)
	default:
		return mergeLWW(shape, base, overlay)
	}
}

// MergeBatches performs an O(N) single-pass hash-join merge of primary records
// with one or more overlay maps, preserving primary order.
func MergeBatches(shape Shape, primary []Record, overlays ...map[string]Record) []Record {
	if len(primary) == 0 {
		return nil
	}
	out := make([]Record, len(primary))
	for i, rec := range primary {
		merged := rec
		for _, ov := range overlays {
			if ov == nil {
				continue
			}
			if other, ok := ov[rec.ID]; ok {
				merged = MergeRecords(shape, merged, other)
			}
		}
		out[i] = merged
	}
	return out
}

func mergeLWW(shape Shape, base, overlay Record) Record {
	if shape.IsACID() {
		if base.Tier == TierSQL && overlay.Tier == TierDatastore {
			return applyWinner(base, overlay)
		}
		if overlay.Tier == TierSQL && base.Tier == TierDatastore {
			return applyWinner(overlay, base)
		}
	}
	if compareLWW(overlay, base) > 0 {
		return applyWinner(overlay, base)
	}
	return applyWinner(base, overlay)
}

func applyWinner(winner, loser Record) Record {
	out := Record{
		ID:        winner.ID,
		Org:       winner.Org,
		Version:   winner.Version,
		Fence:     winner.Fence,
		Tier:      winner.Tier,
		UpdatedAt: winner.UpdatedAt,
	}
	if out.ID == "" {
		out.ID = loser.ID
	}
	if out.Org == "" {
		out.Org = loser.Org
	}

	if n := len(loser.Fields) + len(winner.Fields); n > 0 {
		out.Fields = make(map[string]any, n)
		for k, v := range loser.Fields {
			out.Fields[k] = cloneFieldValue(v)
		}
		for k, v := range winner.Fields {
			out.Fields[k] = cloneFieldValue(v)
		}
	}

	if n := len(loser.BlobRefs) + len(winner.BlobRefs); n > 0 {
		out.BlobRefs = make(map[string]string, n)
		for k, v := range loser.BlobRefs {
			out.BlobRefs[k] = v
		}
		for k, v := range winner.BlobRefs {
			out.BlobRefs[k] = v
		}
	}

	if n := len(loser.Blobs) + len(winner.Blobs); n > 0 {
		out.Blobs = make(map[string][]byte, n)
		for k, v := range loser.Blobs {
			if winRef, hasWinRef := winner.BlobRefs[k]; hasWinRef {
				if loseRef, hasLoseRef := loser.BlobRefs[k]; hasLoseRef && winRef != loseRef {
					continue
				}
			}
			out.Blobs[k] = v
		}
		for k, v := range winner.Blobs {
			out.Blobs[k] = v
		}
	}

	return out
}

func mergeSetUnion(a, b Record) Record {
	winner, loser := a, b
	if compareLWW(b, a) > 0 {
		winner, loser = b, a
	}

	out := Record{
		ID:        winner.ID,
		Org:       winner.Org,
		Version:   maxUint64(a.Version, b.Version),
		Fence:     maxUint64(a.Fence, b.Fence),
		Tier:      higherTier(a.Tier, b.Tier),
		UpdatedAt: maxTime(a.UpdatedAt, b.UpdatedAt),
	}
	if out.ID == "" {
		out.ID = loser.ID
	}
	if out.Org == "" {
		out.Org = loser.Org
	}

	if n := len(a.Fields) + len(b.Fields); n > 0 {
		out.Fields = make(map[string]any, n)
		for k, v := range loser.Fields {
			out.Fields[k] = cloneFieldValue(v)
		}
		for k, v := range winner.Fields {
			if prev, exists := out.Fields[k]; exists {
				out.Fields[k] = unionFieldValue(prev, v, compareLWW(winner, loser) == 0)
			} else {
				out.Fields[k] = cloneFieldValue(v)
			}
		}
	}

	if n := len(a.BlobRefs) + len(b.BlobRefs); n > 0 {
		out.BlobRefs = make(map[string]string, n)
		for k, v := range loser.BlobRefs {
			out.BlobRefs[k] = v
		}
		for k, v := range winner.BlobRefs {
			out.BlobRefs[k] = v
		}
	}

	if n := len(a.Blobs) + len(b.Blobs); n > 0 {
		out.Blobs = make(map[string][]byte, n)
		for k, v := range loser.Blobs {
			out.Blobs[k] = v
		}
		for k, v := range winner.Blobs {
			out.Blobs[k] = v
		}
	}

	return out
}

func mergeEntry(base, overlay Record) Record {
	_, baseHasLedger := base.Fields["entries"]
	_, overlayHasLedger := overlay.Fields["entries"]

	// Hard ACID invariant: for a single entry ID (not an aggregate ledger),
	// SQL strictly overrides Datastore and same-ID retries never double-count.
	if !baseHasLedger && !overlayHasLedger {
		if base.ID != "" && base.ID == overlay.ID {
			return mergeLWW(ShapeEntry, base, overlay)
		}
		if base.Tier == TierSQL && overlay.Tier == TierDatastore {
			return applyWinner(base, overlay)
		}
		if overlay.Tier == TierSQL && base.Tier == TierDatastore {
			return applyWinner(overlay, base)
		}
	}

	// Distinct entries or entry aggregates: dedupe by entry ID so no entry is
	// ever double-counted across retries or replays.
	ledger := make(map[string]int64)
	collectEntries(ledger, base)
	collectEntries(ledger, overlay)

	out := mergeLWW(ShapeEntry, base, overlay)
	if len(ledger) > 0 {
		if out.Fields == nil {
			out.Fields = make(map[string]any, 2)
		}
		var total int64
		for _, amt := range ledger {
			total += amt
		}
		out.Fields["entries"] = ledger
		out.Fields["amount"] = total
	}
	return out
}

func collectEntries(dst map[string]int64, rec Record) {
	if rec.Fields == nil {
		return
	}
	if raw, ok := rec.Fields["entries"]; ok {
		switch m := raw.(type) {
		case map[string]int64:
			for id, amt := range m {
				dst[id] = amt
			}
			return
		case map[string]int:
			for id, amt := range m {
				dst[id] = int64(amt)
			}
			return
		case map[string]any:
			for id, v := range m {
				if amt, ok := asInt64(v); ok {
					dst[id] = amt
				}
			}
			return
		}
	}
	if rec.ID != "" {
		if amt, ok := asInt64(rec.Fields["amount"]); ok {
			dst[rec.ID] = amt
		}
	}
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint32:
		return int64(n), true
	case uint64:
		return int64(n), true
	case float64:
		return int64(n), true
	default:
		return 0, false
	}
}

func unionFieldValue(a, b any, tie bool) any {
	if sa, okA := a.([]string); okA {
		if sb, okB := b.([]string); okB {
			return unionStringSlices(sa, sb)
		}
	}
	if ma, okA := a.(map[string]bool); okA {
		if mb, okB := b.(map[string]bool); okB {
			out := make(map[string]bool, len(ma)+len(mb))
			for k, v := range ma {
				if v {
					out[k] = true
				}
			}
			for k, v := range mb {
				if v {
					out[k] = true
				}
			}
			return out
		}
	}
	if ma, okA := a.(map[string]struct{}); okA {
		if mb, okB := b.(map[string]struct{}); okB {
			out := make(map[string]struct{}, len(ma)+len(mb))
			for k := range ma {
				out[k] = struct{}{}
			}
			for k := range mb {
				out[k] = struct{}{}
			}
			return out
		}
	}
	if tie {
		// Deterministic tie-breaker preserves commutativity (a ⊕ b == b ⊕ a).
		if fmt.Sprint(a) > fmt.Sprint(b) {
			return cloneFieldValue(a)
		}
	}
	return cloneFieldValue(b)
}

func unionStringSlices(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, s := range b {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func cloneFieldValue(v any) any {
	switch x := v.(type) {
	case []string:
		cp := make([]string, len(x))
		copy(cp, x)
		return cp
	case map[string]bool:
		cp := make(map[string]bool, len(x))
		for k, val := range x {
			cp[k] = val
		}
		return cp
	case map[string]struct{}:
		cp := make(map[string]struct{}, len(x))
		for k := range x {
			cp[k] = struct{}{}
		}
		return cp
	case map[string]int64:
		cp := make(map[string]int64, len(x))
		for k, val := range x {
			cp[k] = val
		}
		return cp
	default:
		return v
	}
}

// compareLWW orders two records by (Fence, Version, UpdatedAt, tierPriority).
func compareLWW(a, b Record) int {
	if a.Fence != b.Fence {
		if a.Fence > b.Fence {
			return 1
		}
		return -1
	}
	if a.Version != b.Version {
		if a.Version > b.Version {
			return 1
		}
		return -1
	}
	if !a.UpdatedAt.Equal(b.UpdatedAt) {
		if a.UpdatedAt.After(b.UpdatedAt) {
			return 1
		}
		return -1
	}
	pa, pb := tierPriority(a.Tier), tierPriority(b.Tier)
	if pa != pb {
		if pa > pb {
			return 1
		}
		return -1
	}
	return 0
}

func higherTier(a, b Tier) Tier {
	if tierPriority(b) > tierPriority(a) {
		return b
	}
	return a
}

func maxUint64(a, b uint64) uint64 {
	if b > a {
		return b
	}
	return a
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
