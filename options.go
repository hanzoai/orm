package orm

import (
	"encoding/json"
	"time"

	ormdb "hanzo.ai/orm/db"
)

// Option configures model registration.
type Option[T any] interface {
	apply(meta *Meta)
}

type optionFunc[T any] struct {
	fn func(meta *Meta)
}

func (o *optionFunc[T]) apply(meta *Meta) { o.fn(meta) }

// WithStringKey configures the model to use string IDs instead of auto-allocated int64 IDs.
func WithStringKey[T any]() Option[T] {
	return &optionFunc[T]{fn: func(meta *Meta) {
		meta.StringKey = true
	}}
}

// WithParent sets a function that returns the parent key for new entities.
func WithParent[T any](fn func(DB) Key) Option[T] {
	return &optionFunc[T]{fn: func(meta *Meta) {
		meta.ParentFn = fn
	}}
}

// WithInit sets a custom initialization function called after New().
func WithInit[T any](fn func(DB, *T)) Option[T] {
	return &optionFunc[T]{fn: func(meta *Meta) {
		meta.InitFn = func(db DB, v any) {
			fn(db, v.(*T))
		}
	}}
}

// WithDefaults sets a custom defaults function called on New().
func WithDefaults[T any](fn func(*T)) Option[T] {
	return &optionFunc[T]{fn: func(meta *Meta) {
		meta.DefaultsFn = func(v any) {
			fn(v.(*T))
		}
	}}
}

// WithCache configures per-model cache settings.
func WithCache[T any](cfg CacheConfig) Option[T] {
	return &optionFunc[T]{fn: func(meta *Meta) {
		meta.CacheConfig = &cfg
	}}
}

// WithHome declares the store that holds the kind. The default is SQL.
func WithHome[T any](home ormdb.Home) Option[T] {
	return &optionFunc[T]{fn: func(meta *Meta) {
		meta.Home = home
	}}
}

// WithArchive lets an idle record of the kind move to the archive, filed under
// the organization its orgField names. A kind without it never moves. Fields
// tagged orm:"index" stay in SQL and still answer queries.
func WithArchive[T any](orgField string) Option[T] {
	return &optionFunc[T]{fn: func(meta *Meta) {
		meta.Org = orgField
	}}
}

// WithExpiry says when a record of the kind is over. The mover deletes such
// records for good; they are not archived.
func WithExpiry[T any](dead func(record *T, now time.Time) bool) Option[T] {
	return &optionFunc[T]{fn: func(meta *Meta) {
		meta.Dead = func(data []byte, now time.Time) bool {
			record := new(T)
			return json.Unmarshal(data, record) == nil && dead(record, now)
		}
	}}
}
