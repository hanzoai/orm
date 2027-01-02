package tier

// A datastore kind declared with a hold is written to SQL, with the act it
// records, and reads inside a transaction see SQL only. Once older than the
// hold, the mover inserts a batch into the datastore, reads it back, and
// deletes it from SQL. A hold must be longer than any window a transaction
// counts over.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"hanzo.ai/orm/db"
)

const batch = 500

// held reports a datastore kind that stays in SQL for a time.
func held(kind string) bool {
	s := db.SpecOf(kind)
	return s.Home == db.HomeDatastore && s.Hold > 0
}

// cutoff is the time field's value below which a record of a held kind may
// have left SQL.
func (s *Store) cutoff(kind string) (field, value string) {
	spec := db.SpecOf(kind)
	return spec.TimeField(), s.now().Add(-spec.Hold).UTC().Format(time.RFC3339)
}

func same(a, b []byte) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

// due is the oldest records of kind that have been held long enough.
func (s *Store) due(ctx context.Context, kind string) ([]db.Key, []json.RawMessage, error) {
	field, before := s.cutoff(kind)
	var raws []json.RawMessage
	keys, err := s.DB.Query(kind).FilterField(field, "<", before).Order(field).Limit(batch).GetAll(ctx, &raws)
	return keys, raws, err
}

// Ship moves the records of a held kind that are due to the datastore and
// returns how many.
func (s *Store) Ship(ctx context.Context, kind string) (int, error) {
	if s.events == nil || !held(kind) {
		return 0, nil
	}
	total := 0
	for {
		if err := s.pace(ctx); err != nil {
			return total, err
		}
		keys, raws, err := s.due(ctx, kind)
		if err != nil || len(keys) == 0 {
			return total, err
		}
		there := make([]db.Key, len(keys))
		for i, k := range keys {
			there[i] = s.events.NewKey(kind, k.Encode(), 0, nil)
		}
		if _, err := s.events.PutMulti(ctx, there, raws); err != nil {
			return total, err
		}
		var back []json.RawMessage
		if err := s.events.GetMulti(ctx, there, &back); err != nil {
			return total, err
		}
		for i := range raws {
			if i >= len(back) || !same(raws[i], back[i]) {
				return total, fmt.Errorf("%w: %s %s read back from the datastore", ErrCorrupt, kind, keys[i].Encode())
			}
		}
		moved := 0
		err = s.DB.RunInTransaction(ctx, func(tx db.Transaction) error {
			moved = 0
			for i, k := range keys {
				key := s.NewKey(kind, k.Encode(), 0, nil)
				var now json.RawMessage
				if err := tx.GetForUpdate(key, &now); errors.Is(err, db.ErrNoSuchEntity) {
					continue
				} else if err != nil {
					return err
				}
				// A row changed since the read goes again with the next batch.
				if !same(now, raws[i]) {
					continue
				}
				if err := purge(tx, key); err != nil {
					return err
				}
				moved++
			}
			return nil
		}, nil)
		if err != nil || moved == 0 {
			return total, err
		}
		total += moved
	}
}

// purge removes a row for good in tx.
func purge(tx db.Transaction, key db.Key) error {
	if p, ok := tx.(db.TxPurger); ok {
		return p.Purge(key)
	}
	return errors.New("tier: this database cannot delete for good")
}
