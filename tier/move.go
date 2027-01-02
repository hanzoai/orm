package tier

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"hanzo.ai/orm/db"
)

// How long a record waits untouched before it moves: MinIdle for a kind whose
// records are never read, up to MaxIdle for one whose records all are.
const (
	MinIdle = 30 * 24 * time.Hour
	MaxIdle = 365 * 24 * time.Hour
)

const (
	perFile   = 1000
	sweepAge  = 24 * time.Hour // a file younger than this may belong to a move under way
	moveLimit = time.Hour      // a move older than this gives up, long before sweepAge
)

// Wait is the idle time of a kind, given the share of its records read in the
// last MinIdle.
func Wait(share float64) time.Duration {
	return MinIdle + time.Duration(share*float64(MaxIdle-MinIdle))
}

// Line is what was measured of one kind.
type Line struct {
	Kind      string
	Records   int
	Bytes     int
	Share     float64 // of records read in the last MinIdle
	Wait      time.Duration
	Idle      int // records that have waited long enough
	IdleBytes int
	Measuring bool // reads are not yet measured long enough to move anything
}

func (l Line) String() string {
	state := fmt.Sprintf("%d records (%d bytes) ready to move", l.Idle, l.IdleBytes)
	if l.Measuring {
		state = "measuring reads, nothing moves yet"
	}
	return fmt.Sprintf("%s: %d records, %d bytes, %.0f%% read in %d days, moves after %d days idle; %s",
		l.Kind, l.Records, l.Bytes, 100*l.Share, int(MinIdle.Hours()/24), int(l.Wait.Hours()/24), state)
}

// score orders kinds: large and unread first.
func (l Line) score() float64 { return float64(l.Bytes) * (1 - l.Share) }

// walk calls fn for every live row of kind, in key order.
func (s *Store) walk(ctx context.Context, kind string, fn func(id string, raw []byte) error) error {
	last := ""
	for {
		w, ok := s.DB.Query(kind).(db.Walker)
		if !ok {
			return fmt.Errorf("tier: %s cannot be walked in key order", kind)
		}
		var raws []json.RawMessage
		keys, err := w.After(last).Limit(perFile).GetAll(ctx, &raws)
		if err != nil || len(keys) == 0 {
			return err
		}
		if len(keys) != len(raws) {
			return fmt.Errorf("tier: %s returned %d keys for %d records", kind, len(keys), len(raws))
		}
		for i, k := range keys {
			if err := fn(k.Encode(), raws[i]); err != nil {
				return err
			}
		}
		last = keys[len(keys)-1].Encode()
	}
}

// readAt is when a record was last read, zero if never.
func readAt(get getter, key db.Key) (time.Time, error) {
	var at stamp
	err := get(key, &at)
	if errors.Is(err, db.ErrNoSuchEntity) {
		return time.Time{}, nil
	}
	return time.Unix(at.At, 0), err
}

// changedAt is a record's updatedAt. A record without one is not moved.
func changedAt(raw []byte) (time.Time, bool) {
	var row struct {
		UpdatedAt time.Time `json:"updatedAt"`
	}
	if json.Unmarshal(raw, &row) != nil || row.UpdatedAt.IsZero() {
		return time.Time{}, false
	}
	return row.UpdatedAt, true
}

func orgOf(kind string, raw []byte) string {
	var row map[string]any
	if json.Unmarshal(raw, &row) != nil {
		return ""
	}
	org, _ := row[db.SpecOf(kind).Org].(string)
	return org
}

// Plan measures every kind that may move, largest and least read first.
func (s *Store) Plan(ctx context.Context) ([]Line, error) {
	// Reads are measured from the first plan; nothing moves until they have
	// been measured for MinIdle.
	if _, err := s.DB.CreateIfAbsent(ctx, s.since(), stamp{At: s.now().Unix()}); err != nil {
		return nil, err
	}
	var since stamp
	if err := s.DB.Get(ctx, s.since(), &since); err != nil {
		return nil, err
	}
	measuring := s.now().Sub(time.Unix(since.At, 0)) < MinIdle
	get := func(k db.Key, dst any) error { return s.DB.Get(ctx, k, dst) }

	var lines []Line
	for _, kind := range db.Archivable() {
		type row struct {
			size  int
			touch time.Time // changed or read, whichever is later
		}
		var rows []row
		line := Line{Kind: kind, Measuring: measuring}
		read := 0
		err := s.walk(ctx, kind, func(id string, raw []byte) error {
			if markOf(raw) != nil {
				return nil
			}
			at, err := readAt(get, s.useKey(kind, id))
			if err != nil {
				return err
			}
			if s.now().Sub(at) < MinIdle {
				read++
			}
			line.Records++
			line.Bytes += len(raw)
			if changed, ok := changedAt(raw); ok && orgOf(kind, raw) != "" {
				if at.After(changed) {
					changed = at
				}
				rows = append(rows, row{len(raw), changed})
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if line.Records > 0 {
			line.Share = float64(read) / float64(line.Records)
		}
		line.Wait = Wait(line.Share)
		for _, r := range rows {
			if !measuring && s.now().Sub(r.touch) >= line.Wait {
				line.Idle++
				line.IdleBytes += r.size
			}
		}
		lines = append(lines, line)
	}
	slices.SortStableFunc(lines, func(a, b Line) int {
		switch x, y := a.score(), b.score(); {
		case x > y:
			return -1
		case x < y:
			return 1
		}
		return 0
	})
	return lines, nil
}

// Run does one pass of the mover: it deletes what is over, once a day; ships
// what has been held; archives what is idle; and removes files nothing points
// at.
func (s *Store) Run(ctx context.Context) ([]Line, error) {
	for _, kind := range db.Expiring() {
		ran := s.NewKey("_use", usePrefix+"expired:"+kind, 0, nil)
		last, err := readAt(func(k db.Key, dst any) error { return s.DB.Get(ctx, k, dst) }, ran)
		if err != nil {
			return nil, err
		}
		if s.now().Sub(last) < 24*time.Hour {
			continue
		}
		if _, err := s.Expire(ctx, kind); err != nil {
			return nil, err
		}
		if _, err := s.DB.Put(ctx, ran, stamp{At: s.now().Unix()}); err != nil {
			return nil, err
		}
	}
	for _, kind := range db.Held() {
		if _, err := s.Ship(ctx, kind); err != nil {
			return nil, err
		}
	}
	if s.files == nil {
		return nil, nil
	}
	lines, err := s.Plan(ctx)
	if err != nil {
		return nil, err
	}
	for _, l := range lines {
		if l.Idle > 0 {
			if _, err := s.Move(ctx, l.Kind, l.Wait); err != nil {
				return lines, err
			}
		}
		if err := s.Sweep(ctx, l.Kind); err != nil {
			return lines, err
		}
	}
	return lines, nil
}

// Report says what Run would do now, and changes no record.
func (s *Store) Report(ctx context.Context) (string, error) {
	var b strings.Builder
	for _, kind := range db.Expiring() {
		over := 0
		err := s.aged(ctx, kind, func(_ string, raw []byte) error {
			if db.SpecOf(kind).Dead(raw, s.now()) {
				over++
			}
			return nil
		})
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "%s: %d records are over and would be deleted\n", kind, over)
	}
	for _, kind := range db.Held() {
		field, before := s.cutoff(kind)
		n, err := s.DB.Query(kind).FilterField(field, "<", before).Count(ctx)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "%s: %d records would move to the datastore\n", kind, n)
	}
	if s.files != nil {
		lines, err := s.Plan(ctx)
		if err != nil {
			return "", err
		}
		for _, l := range lines {
			fmt.Fprintln(&b, l)
		}
	}
	return b.String(), nil
}

// Move archives the records of kind that nobody changed or read for wait, and
// returns how many moved. It is safe to stop at any point and to run twice at
// once.
func (s *Store) Move(ctx context.Context, kind string, wait time.Duration) (int, error) {
	if !archived(kind) {
		return 0, fmt.Errorf("tier: %s is not declared to move", kind)
	}
	get := func(k db.Key, dst any) error { return s.DB.Get(ctx, k, dst) }
	cutoff := s.now().Add(-wait)
	batches := map[string]map[string][]byte{} // org → id → record
	moved := 0
	flush := func(org string) error {
		n, err := s.file(ctx, org, kind, batches[org], cutoff)
		moved += n
		delete(batches, org)
		return err
	}
	err := s.walk(ctx, kind, func(id string, raw []byte) error {
		changed, ok := changedAt(raw)
		org := orgOf(kind, raw)
		if !ok || org == "" || markOf(raw) != nil || changed.After(cutoff) {
			return nil
		}
		at, err := readAt(get, s.useKey(kind, id))
		if err != nil || at.After(cutoff) {
			return err
		}
		if batches[org] == nil {
			batches[org] = map[string][]byte{}
		}
		batches[org][id] = raw
		if len(batches[org]) >= perFile {
			return flush(org)
		}
		return nil
	})
	if err != nil {
		return moved, err
	}
	for org := range batches {
		if err := flush(org); err != nil {
			return moved, err
		}
	}
	return moved, nil
}

// file writes one archive file, reads it back, then replaces each record that has
// not changed with its short row.
func (s *Store) file(ctx context.Context, org, kind string, records map[string][]byte, cutoff time.Time) (int, error) {
	started := time.Now()
	name, err := s.write(ctx, org, kind, records)
	if err != nil {
		return 0, err
	}
	s.forgetCache()
	back, err := s.open(ctx, org, kind, name)
	if err != nil {
		return 0, err
	}
	for id, doc := range records {
		if digest(back[id]) != digest(doc) {
			return 0, fmt.Errorf("%w: %s %s read back", ErrCorrupt, kind, id)
		}
	}
	moved, gone := 0, false
	for id, doc := range records {
		if err := s.pace(ctx); err != nil {
			return moved, err
		}
		if time.Since(started) > moveLimit {
			return moved, errors.New("tier: move took too long")
		}
		key := s.NewKey(kind, id, 0, nil)
		replaced := false
		err := s.DB.RunInTransaction(ctx, func(tx db.Transaction) error {
			replaced = false
			var at stamp
			if err := tx.Get(s.goneKey(org), &at); !errors.Is(err, db.ErrNoSuchEntity) {
				gone = err == nil
				return err
			}
			var now json.RawMessage
			if err := tx.GetForUpdate(key, &now); errors.Is(err, db.ErrNoSuchEntity) {
				return nil
			} else if err != nil {
				return err
			}
			if digest(now) != digest(doc) {
				return nil
			}
			read, err := readAt(tx.Get, s.useKey(kind, id))
			if err != nil || read.After(cutoff) {
				return err
			}
			row, err := short(kind, doc, mark{File: name, Sum: digest(doc), Org: org})
			if err != nil {
				return err
			}
			_, err = tx.Put(key, row)
			replaced = err == nil
			return err
		}, nil)
		if err != nil {
			return moved, err
		}
		if gone {
			break
		}
		if replaced {
			moved++
		}
	}
	if moved == 0 || gone {
		return moved, s.files.Delete(ctx, name)
	}
	return moved, nil
}

// short is the row that stays: the kept fields and the mark.
func short(kind string, doc []byte, m mark) (json.RawMessage, error) {
	var full map[string]json.RawMessage
	if err := json.Unmarshal(doc, &full); err != nil {
		return nil, err
	}
	row := map[string]any{markField: m}
	for name, value := range full {
		if kept(kind, name) || slices.ContainsFunc(db.SpecOf(kind).Keep, func(p string) bool {
			return strings.HasPrefix(p, name+".")
		}) {
			row[name] = value
		}
	}
	return json.Marshal(row)
}

// Sweep removes archive files of kind that no row points at, left by a move that
// stopped or by records since restored or deleted.
func (s *Store) Sweep(ctx context.Context, kind string) error {
	used := map[string]bool{}
	err := s.walk(ctx, kind, func(_ string, raw []byte) error {
		if m := markOf(raw); m != nil {
			used[m.File] = true
		}
		return nil
	})
	if err != nil {
		return err
	}
	all, err := s.files.List(ctx, "")
	if err != nil {
		return err
	}
	for _, f := range all {
		if part := strings.Split(f.Name, "/"); len(part) != 3 || part[1] != kind {
			continue
		}
		if !used[f.Name] && s.now().Sub(f.Time) >= sweepAge {
			if err := s.files.Delete(ctx, f.Name); err != nil {
				return err
			}
		}
	}
	return nil
}

// Forget deletes an organization's archived records: its short rows and its
// files. No move or restore files or returns them afterwards. Run it again if it
// stops part way.
func (s *Store) Forget(ctx context.Context, org string) error {
	if org == "" {
		return errors.New("tier: no organization")
	}
	if _, err := s.DB.Put(ctx, s.goneKey(org), stamp{At: s.now().Unix()}); err != nil {
		return err
	}
	for _, kind := range db.Archivable() {
		var ids []string
		err := s.walk(ctx, kind, func(id string, raw []byte) error {
			if m := markOf(raw); m != nil && m.Org == org {
				ids = append(ids, id)
			}
			return nil
		})
		if err != nil {
			return err
		}
		for _, id := range ids {
			key := s.NewKey(kind, id, 0, nil)
			err := s.DB.RunInTransaction(ctx, func(tx db.Transaction) error {
				var raw json.RawMessage
				if err := tx.GetForUpdate(key, &raw); err != nil || markOf(raw) == nil {
					return err
				}
				// A deleted row keeps its document, so empty it first.
				if _, err := tx.Put(key, struct{}{}); err != nil {
					return err
				}
				return tx.Delete(key)
			}, nil)
			if err != nil {
				return err
			}
		}
	}
	files, err := s.files.List(ctx, digest([]byte(org))+"/")
	if err != nil {
		return err
	}
	for _, f := range files {
		if err := s.files.Delete(ctx, f.Name); err != nil {
			return err
		}
	}
	s.forgetCache()
	return nil
}
