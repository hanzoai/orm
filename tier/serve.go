package tier

import (
	"context"
	"encoding/json"
	"errors"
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

// Expire deletes for good the records of kind that its rule says are over, and
// returns how many.
func (s *Store) Expire(ctx context.Context, kind string) (int, error) {
	dead := db.SpecOf(kind).Dead
	if dead == nil {
		return 0, nil
	}
	var ids []string
	err := s.walk(ctx, kind, func(id string, raw []byte) error {
		if dead(raw, s.now()) {
			ids = append(ids, id)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	purger, ok := s.DB.(db.Purger)
	n := 0
	for _, id := range ids {
		if err := s.pace(ctx); err != nil {
			return n, err
		}
		key := s.NewKey(kind, id, 0, nil)
		var raw json.RawMessage
		if err := s.DB.Get(ctx, key, &raw); errors.Is(err, db.ErrNoSuchEntity) {
			continue
		} else if err != nil {
			return n, err
		}
		// It may have been renewed since the walk.
		if !dead(raw, s.now()) {
			continue
		}
		if ok {
			err = purger.Purge(ctx, key)
		} else {
			err = s.DB.Delete(ctx, key)
		}
		if err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}
