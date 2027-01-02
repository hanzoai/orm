package tier

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"hanzo.ai/orm/db"
)

// Drain moves an event kind out of SQL, once: copy, compare, then delete. It
// changes nothing unless apply is set, and deletes only when every record is in
// the datastore and the sample matches. Run it after the service writes the
// kind to the datastore, so nothing new arrives in SQL.

const (
	drainBatch = 500
	sampleOne  = 100 // one record in this many is compared field by field
)

// Day is the count of one day's records. Records without a time are day "".
type Day struct {
	Day       string
	SQL       int
	Datastore int // of those in SQL, how many the datastore holds
}

// Report is what Drain found and did.
type Report struct {
	Days     []Day
	Sampled  int
	Differed []string // ids whose sample did not match
	Copied   int
	Deleted  int
}

// Complete reports whether the datastore holds all that SQL does.
func (r Report) Complete() bool {
	return len(r.Differed) == 0 && !slices.ContainsFunc(r.Days, func(d Day) bool { return d.SQL != d.Datastore })
}

func (r Report) String() string {
	var b strings.Builder
	for _, d := range r.Days {
		fmt.Fprintf(&b, "%-10s sql %d datastore %d\n", d.Day, d.SQL, d.Datastore)
	}
	fmt.Fprintf(&b, "sampled %d, differed %d, copied %d, deleted %d, complete %t\n",
		r.Sampled, len(r.Differed), r.Copied, r.Deleted, r.Complete())
	return b.String()
}

func dayOf(raw []byte) string {
	var row struct {
		CreatedTime string `json:"createdTime"`
		CreatedAt   string `json:"createdAt"`
	}
	_ = json.Unmarshal(raw, &row)
	at := row.CreatedTime
	if at == "" {
		at = row.CreatedAt
	}
	return at[:min(len(at), 10)]
}

func same(a, b []byte) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

// Drain compares and, with apply, moves kind from sql to events. sql is the
// database itself, not a Store.
func Drain(ctx context.Context, sql, events db.DB, kind string, apply bool) (Report, error) {
	var r Report
	if db.SpecOf(kind).Home != db.HomeDatastore {
		return r, fmt.Errorf("tier: %s is not declared an event", kind)
	}
	days := map[string]*Day{}
	var ids []string
	seen := 0
	err := New(sql, Stores{}).walk(ctx, kind, func(id string, raw []byte) error {
		day := dayOf(raw)
		if days[day] == nil {
			days[day] = &Day{Day: day}
		}
		days[day].SQL++
		key := events.NewKey(kind, id, 0, nil)
		var there json.RawMessage
		err := events.Get(ctx, key, &there)
		if errors.Is(err, db.ErrNoSuchEntity) {
			if !apply {
				return nil
			}
			if _, err := events.Put(ctx, key, json.RawMessage(raw)); err != nil {
				return err
			}
			r.Copied++
			err = events.Get(ctx, key, &there)
			if err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		days[day].Datastore++
		if seen%sampleOne == 0 {
			r.Sampled++
			if !same(raw, there) {
				r.Differed = append(r.Differed, id)
			}
		}
		seen++
		ids = append(ids, id)
		return nil
	})
	if err != nil {
		return r, err
	}
	for _, day := range slices.Sorted(maps.Keys(days)) {
		r.Days = append(r.Days, *days[day])
	}
	if !apply || !r.Complete() {
		return r, nil
	}
	purger, ok := sql.(db.Purger)
	if !ok {
		return r, errors.New("tier: this database cannot delete for good")
	}
	for batch := range slices.Chunk(ids, drainBatch) {
		for _, id := range batch {
			if err := purger.Purge(ctx, sql.NewKey(kind, id, 0, nil)); err != nil {
				return r, err
			}
			r.Deleted++
		}
		if err := ctx.Err(); err != nil {
			return r, err
		}
	}
	return r, nil
}
