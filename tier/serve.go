package tier

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"hanzo.ai/orm/db"
)

const (
	every    = time.Hour
	rest     = 20 * time.Millisecond // between records the mover touches
	slowRest = time.Second           // while requests are slower than usual
	floor    = 5 * time.Millisecond  // times under this are never slow
)

var errNotLeader = errors.New("tier: the lease moved to another server")

// observe records how long a read or write took, from started.
func (s *Store) observe(started time.Time) {
	d := time.Since(started)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.slow == 0 {
		s.fast, s.slow = d, d
		return
	}
	s.fast += (d - s.fast) / 8
	s.slow += (d - s.slow) / 512
}

// busy reports whether recent reads and writes take twice their usual time.
func (s *Store) busy() bool {
	if s.times != nil {
		s = s.times
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fast > floor && s.fast > 2*s.slow
}

// pace rests between records while serving, longer while requests are slow, and
// stops the pass when the lease is gone.
func (s *Store) pace(ctx context.Context) error {
	if s.lead == nil {
		return ctx.Err()
	}
	for {
		if !s.lead(ctx) {
			return errNotLeader
		}
		wait, busy := rest, s.busy()
		if busy {
			wait = slowRest
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		if !busy {
			return nil
		}
		// Requests that stopped arriving must not leave the mover waiting.
		t := s.times
		if t == nil {
			t = s
		}
		t.mu.Lock()
		t.fast -= (t.fast - t.slow) / 8
		t.mu.Unlock()
	}
}

// Serve runs the mover every hour until ctx ends, on the server that holds the
// lease. lead reports whether this one does; it is asked often, so it must be
// cheap.
func (s *Store) Serve(ctx context.Context, lead func(context.Context) bool) error {
	if lead == nil {
		return errors.New("tier: Serve needs the lease")
	}
	// The mover is a copy of the store that paces itself; it shares the files
	// and the database.
	mover := &Store{DB: s.DB, events: s.events, files: s.files, key: s.key, now: s.now, used: map[string]int64{}, lead: lead, times: s}
	for {
		if lead(ctx) {
			lines, err := mover.Run(ctx)
			for _, l := range lines {
				slog.Info("tier", "measured", l.String())
			}
			if err != nil && !errors.Is(err, errNotLeader) && ctx.Err() == nil {
				slog.Error("tier: the mover stopped", "error", err)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(every):
		}
	}
}

// aged calls fn for the records of kind old enough to be asked whether they are
// over, resting between pages.
func (s *Store) aged(ctx context.Context, kind string, fn func(id string, raw []byte) error) error {
	spec := db.SpecOf(kind)
	before := s.now().Add(-spec.MinAge).UTC().Format(time.RFC3339)
	last := ""
	for {
		q := s.DB.Query(kind)
		if spec.Since != "" {
			q = q.FilterField(spec.Since, "<", before)
		}
		w, ok := q.(db.Walker)
		if !ok {
			return fmt.Errorf("tier: %s cannot be walked in key order", kind)
		}
		var raws []json.RawMessage
		keys, err := w.After(last).Limit(perFile).GetAll(ctx, &raws)
		if err != nil || len(keys) == 0 {
			return err
		}
		for i, k := range keys {
			if err := fn(k.Encode(), raws[i]); err != nil {
				return err
			}
		}
		last = keys[len(keys)-1].Encode()
		if err := s.pace(ctx); err != nil {
			return err
		}
	}
}

// Expire deletes for good the records of kind that its rule says are over, and
// returns how many. Each is asked again in the transaction that deletes it, so
// one renewed meanwhile stays.
func (s *Store) Expire(ctx context.Context, kind string) (int, error) {
	dead := db.SpecOf(kind).Dead
	if dead == nil {
		return 0, nil
	}
	n := 0
	err := s.aged(ctx, kind, func(id string, raw []byte) error {
		if !dead(raw, s.now()) {
			return nil
		}
		if err := s.pace(ctx); err != nil {
			return err
		}
		key := s.NewKey(kind, id, 0, nil)
		gone := false
		err := s.DB.RunInTransaction(ctx, func(tx db.Transaction) error {
			gone = false
			var now json.RawMessage
			if err := tx.GetForUpdate(key, &now); errors.Is(err, db.ErrNoSuchEntity) {
				return nil
			} else if err != nil {
				return err
			}
			if !dead(now, s.now()) {
				return nil
			}
			err := purge(tx, key)
			gone = err == nil
			return err
		}, nil)
		if gone && err == nil {
			n++
		}
		return err
	})
	return n, err
}
