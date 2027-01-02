package orm

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ormdb "hanzo.ai/orm/db"
)

// Model is a generic mixin embedded in every ORM entity.
// It replaces mixin.Model from commerce with type-safe generics.
//
// Usage:
//
//	type PaymentIntent struct {
//	    orm.Model[PaymentIntent]
//	    Amount   int64  `json:"amount"`
//	    Currency string `json:"currency" orm:"default:usd"`
//	}
//
//	func init() { orm.Register[PaymentIntent]("payment-intent") }
type Model[T any] struct {
	db        DB     `json:"-"`
	parent    Key    `json:"-"`
	key       Key    `json:"-"`
	namespace string `json:"-"`
	snapshot  []byte `json:"-"` // JSON snapshot from last DB load, for old-entity hooks
	mock      bool

	// Persisted fields
	Id_       string    `json:"id,omitempty"`
	CreatedAt time.Time `json:"createdAt,omitempty"`
	UpdatedAt time.Time `json:"updatedAt,omitempty"`
	Deleted   bool      `json:"deleted,omitempty"`
}

// Init wires the model to a database. Called by New[T] and by the compat layer.
func (m *Model[T]) Init(db DB) {
	m.db = db
}

// DB returns the database this model is wired to.
func (m *Model[T]) DB() DB {
	return m.db
}

// SetDB replaces the database reference (used during transaction rebinding).
func (m *Model[T]) SetDB(db DB) {
	m.db = db
}

// Namespace returns the entity's namespace for multi-tenant isolation.
func (m *Model[T]) Namespace() string {
	return m.namespace
}

// SetNamespace sets the entity's namespace for multi-tenant isolation.
func (m *Model[T]) SetNamespace(ns string) {
	m.namespace = ns
}

// ormModel enables zero-reflection extraction of embedded *Model[T] in getModel[T].
func (m *Model[T]) ormModel() *Model[T] {
	return m
}

// Kind returns the registered kind string for T.
func (m Model[T]) Kind() string {
	typ := reflect.TypeFor[T]()
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	meta, ok := LookupType(typ)
	if !ok {
		panic(fmt.Sprintf("orm: type %v not registered", typ))
	}
	return meta.Kind
}

// Id returns the entity's string ID, allocating a new key if needed.
func (m *Model[T]) Id() string {
	if m.Id_ == "" {
		m.Key()
	}
	return m.Id_
}

// SetId sets the entity's ID directly and invalidates the cached key.
func (m *Model[T]) SetId(id string) {
	m.Id_ = id
	m.key = nil // force Key() to regenerate from new Id_
}

// Key returns the entity's datastore key, allocating one if necessary.
func (m *Model[T]) Key() Key {
	if m.key != nil {
		return m.key
	}

	// Regenerate from Id_ if available
	if m.Id_ != "" {
		kind := m.Kind()
		m.key = m.db.NewKey(kind, m.Id_, 0, m.parent)
		return m.key
	}

	// Allocate new key
	kind := m.Kind()
	meta := MustLookup(kind)

	if meta.ParentFn != nil && m.parent == nil {
		m.parent = meta.ParentFn(m.db)
	}

	if meta.StringKey {
		m.key = m.db.NewIncompleteKey(kind, m.parent)
	} else {
		ids, err := m.db.AllocateIDs(kind, m.parent, 1)
		if err != nil {
			// Fallback to incomplete key
			m.key = m.db.NewIncompleteKey(kind, m.parent)
		} else {
			m.key = ids[0]
		}
	}

	// Update Id_ from key
	m.updateIdFromKey()
	return m.key
}

// SetKey sets the entity's key.
func (m *Model[T]) SetKey(key Key) {
	m.key = key
	if key != nil {
		p := key.Parent()
		if p != nil {
			m.parent = p
		}
		m.updateIdFromKey()
	}
}

// Parent returns the parent key.
func (m *Model[T]) Parent() Key {
	return m.parent
}

// SetParent sets the parent key.
func (m *Model[T]) SetParent(parent Key) {
	m.parent = parent
}

// SetMock enables mock mode (no actual DB operations).
func (m *Model[T]) SetMock(mock bool) {
	m.mock = mock
}

// IsMock returns whether the model is in mock mode.
func (m *Model[T]) IsMock() bool {
	return m.mock
}

// Created returns true if the entity has been persisted at least once.
func (m *Model[T]) Created() bool {
	return !m.CreatedAt.IsZero()
}

// self returns a pointer to the outermost struct that embeds this Model.
// This relies on the fact that Model[T] is always embedded as the first field.
func (m *Model[T]) self() *T {
	// We use unsafe pointer arithmetic equivalent via reflect.
	// The Model[T] is embedded in T, so we can recover *T from *Model[T].
	return (*T)(reflect.NewAt(
		reflect.TypeFor[T](),
		reflect.ValueOf(m).UnsafePointer(),
	).UnsafePointer())
}

// captureSnapshot saves a JSON snapshot of the current state for old-entity hooks.
func (m *Model[T]) captureSnapshot() {
	m.snapshot, _ = json.Marshal(m.self())
}

// oldFromSnapshot reconstructs the old entity from the last-loaded snapshot.
// If no snapshot exists (entity was never loaded from DB), returns a clone of current state.
func (m *Model[T]) oldFromSnapshot() *T {
	if len(m.snapshot) == 0 {
		return m.Clone()
	}
	old := new(T)
	json.Unmarshal(m.snapshot, old)
	return old
}

// PutCtx persists the entity with context, setting timestamps.
func (m *Model[T]) PutCtx(ctx context.Context) error {
	now := time.Now()
	if !m.Created() {
		m.CreatedAt = now
	}
	m.UpdatedAt = now

	if m.mock {
		return m.mockPut()
	}

	entity := m.self()

	// Auto-serialize underscore fields before save
	if meta, ok := LookupType(reflect.TypeFor[T]()); ok && len(meta.serializedFields) > 0 {
		if err := serializeFieldsWithMeta(entity, meta); err != nil {
			return fmt.Errorf("orm: serialize: %w", err)
		}
	}

	key, err := m.db.Put(ctx, m.Key(), entity)
	if err != nil {
		return err
	}

	if key != nil && m.key == nil {
		m.SetKey(key)
	}

	// Update snapshot after successful write
	m.captureSnapshot()

	return nil
}

// Put persists the entity, setting timestamps.
func (m *Model[T]) Put() error {
	return m.PutCtx(context.Background())
}

// CreateCtx persists a new entity with context, executing Before/AfterCreate hooks.
func (m *Model[T]) CreateCtx(ctx context.Context) error {
	entity := m.self()

	if hook, ok := any(entity).(BeforeCreator); ok {
		if err := hook.BeforeCreate(); err != nil {
			return err
		}
	}

	if err := m.PutCtx(ctx); err != nil {
		return err
	}

	if hook, ok := any(entity).(AfterCreator); ok {
		if err := hook.AfterCreate(); err != nil {
			return err
		}
	}

	return nil
}

// Create persists a new entity, executing Before/AfterCreate hooks.
func (m *Model[T]) Create() error {
	return m.CreateCtx(context.Background())
}

// MustCreate persists a new entity or panics.
func (m *Model[T]) MustCreate() {
	if err := m.Create(); err != nil {
		panic(fmt.Sprintf("orm: MustCreate: %v", err))
	}
}

// UpdateCtx persists changes with context, executing Before/AfterUpdate hooks.
// The hooks receive the old entity state (from last DB load) for diffing.
func (m *Model[T]) UpdateCtx(ctx context.Context) error {
	entity := m.self()
	beforeHook, hasBefore := any(entity).(BeforeUpdater[T])
	afterHook, hasAfter := any(entity).(AfterUpdater[T])

	var old *T
	if hasBefore || hasAfter {
		old = m.oldFromSnapshot()
	}

	if hasBefore {
		if err := beforeHook.BeforeUpdate(old); err != nil {
			return err
		}
	}

	if err := m.PutCtx(ctx); err != nil {
		return err
	}

	if hasAfter {
		if err := afterHook.AfterUpdate(old); err != nil {
			return err
		}
	}

	return nil
}

// Update persists changes, executing Before/AfterUpdate hooks.
func (m *Model[T]) Update() error {
	return m.UpdateCtx(context.Background())
}

// MustUpdate persists changes or panics.
func (m *Model[T]) MustUpdate() {
	if err := m.Update(); err != nil {
		panic(fmt.Sprintf("orm: MustUpdate: %v", err))
	}
}

// DeleteCtx removes the entity with context, executing Before/AfterDelete hooks.
func (m *Model[T]) DeleteCtx(ctx context.Context) error {
	if m.mock {
		return nil
	}

	entity := m.self()

	if hook, ok := any(entity).(BeforeDeleter); ok {
		if err := hook.BeforeDelete(); err != nil {
			return err
		}
	}

	if err := m.db.Delete(ctx, m.key); err != nil {
		return err
	}

	if hook, ok := any(entity).(AfterDeleter); ok {
		if err := hook.AfterDelete(); err != nil {
			return err
		}
	}

	return nil
}

// Delete removes the entity, executing Before/AfterDelete hooks.
func (m *Model[T]) Delete() error {
	return m.DeleteCtx(context.Background())
}

// MustDelete removes the entity or panics.
func (m *Model[T]) MustDelete() {
	if err := m.Delete(); err != nil {
		panic(fmt.Sprintf("orm: MustDelete: %v", err))
	}
}

// Get loads the entity by its current key.
func (m *Model[T]) Get(key Key) error {
	if key != nil {
		m.SetKey(key)
	}

	entity := m.self()
	if err := m.db.Get(nil, m.key, entity); err != nil {
		return err
	}

	// Capture snapshot for old-entity hooks in Update()
	m.captureSnapshot()

	// Auto-deserialize underscore fields after load
	if meta, ok := LookupType(reflect.TypeFor[T]()); ok && len(meta.serializedFields) > 0 {
		return deserializeFieldsWithMeta(entity, meta)
	}
	return nil
}

// GetById loads the entity by its string ID.
func (m *Model[T]) GetById(id string) error {
	entity := m.self()
	kind := m.Kind()

	q := m.db.Query(kind)
	key, ok, err := q.ById(id, entity)
	if err != nil {
		return err
	}
	if !ok {
		return ErrNotFound
	}

	m.SetKey(key)

	// Capture snapshot for old-entity hooks
	m.captureSnapshot()

	// Auto-deserialize
	if meta, ok := LookupType(reflect.TypeFor[T]()); ok && len(meta.serializedFields) > 0 {
		return deserializeFieldsWithMeta(entity, meta)
	}
	return nil
}

// GetByIdForUpdate is GetById + row-level exclusive lock. Only valid inside
// an enclosing RunInTransactionWith block. The lock is held for the lifetime
// of the transaction; concurrent GetByIdForUpdate callers block until commit.
func (m *Model[T]) GetByIdForUpdate(id string) error {
	entity := m.self()
	kind := m.Kind()
	key := m.db.NewKey(kind, id, 0, nil)
	if err := m.db.GetForUpdate(context.Background(), key, entity); err != nil {
		return err
	}
	m.SetKey(key)
	m.captureSnapshot()
	if meta, ok := LookupType(reflect.TypeFor[T]()); ok && len(meta.serializedFields) > 0 {
		return deserializeFieldsWithMeta(entity, meta)
	}
	return nil
}

// Exists checks if the entity exists in the database.
func (m *Model[T]) Exists() (bool, error) {
	kind := m.Kind()
	q := m.db.Query(kind)
	return q.KeyExists(m.Key())
}

// Clone creates a deep copy of the entity via JSON round-trip.
func (m *Model[T]) Clone() *T {
	entity := m.self()
	data, err := json.Marshal(entity)
	if err != nil {
		return new(T)
	}
	clone := new(T)
	json.Unmarshal(data, clone)
	return clone
}

// JSON serializes the entity to JSON bytes.
func (m *Model[T]) JSON() []byte {
	data, _ := json.Marshal(m.self())
	return data
}

// JSONString serializes the entity to a JSON string.
func (m *Model[T]) JSONString() string {
	return string(m.JSON())
}

// Query returns a typed model query for this entity.
func (m *Model[T]) Query() *ModelQuery[T] {
	return &ModelQuery[T]{
		model: m,
		query: m.db.Query(m.Kind()),
	}
}

// updateIdFromKey updates Id_ from the current key.
func (m *Model[T]) updateIdFromKey() {
	if m.key == nil {
		return
	}
	if sid := m.key.StringID(); sid != "" {
		m.Id_ = sid
	} else if m.key.Encode() != "" {
		m.Id_ = m.key.Encode()
	}
}

func (m *Model[T]) mockPut() error {
	if m.key == nil {
		kind := m.Kind()
		m.key = m.db.NewKey(kind, fmt.Sprintf("mock-%d", time.Now().UnixNano()), 0, m.parent)
		m.updateIdFromKey()
	}
	return nil
}

// models holds metadata for every registered model type.
// Writes are serialized by mu and publish copy-on-write maps via atomic pointers
// so Lookup/LookupType on the hot path are completely lock-free.
var models = newRegistry()

type registry struct {
	mu     sync.Mutex
	byKind atomic.Pointer[map[string]*Meta]
	byType atomic.Pointer[map[reflect.Type]*Meta]
}

func newRegistry() *registry {
	r := &registry{}
	k := make(map[string]*Meta)
	t := make(map[reflect.Type]*Meta)
	r.byKind.Store(&k)
	r.byType.Store(&t)
	return r
}

// parsedDefault holds a pre-parsed struct tag default value with its cached field index.
type parsedDefault struct {
	fieldIndex int
	kind       reflect.Kind
	isDuration bool
	strVal     string
	intVal     int64
	uintVal    uint64
	floatVal   float64
	boolVal    bool
	durVal     time.Duration
}

// Meta holds parsed metadata for a registered model type.
type Meta struct {
	Kind        string
	Type        reflect.Type // the concrete struct type T (not *T)
	StringKey   bool
	ParentFn    func(DB) Key                 // optional parent key factory
	InitFn      func(DB, any)                // optional custom init
	DefaultsFn  func(any)                    // optional custom defaults
	Defaults    map[string]string            // field name → default value from tags
	Serialized  map[string]string            // JSON field name → underscore field name
	Indexes     []string                     // JSON paths of fields tagged orm:"index"
	CacheConfig *CacheConfig                 // per-model cache settings (nil = use global)
	Home        ormdb.Home                   // the store that holds the kind
	Org         string                       // set when idle records may be archived
	Dead        func([]byte, time.Time) bool // says a record is over
	Since       string                       // the field MinAge is measured from
	MinAge      time.Duration
	Hold        time.Duration // how long a datastore kind stays in SQL
	OrgColumn   string
	TimeColumn  string

	parsedDefaults   []parsedDefault
	serializedFields []serializedField
}

// CacheConfig controls per-model caching behavior.
type CacheConfig struct {
	Enabled   bool
	EntityTTL int // seconds, 0 = use global default
	QueryTTL  int // seconds, 0 = use global default
}

// serializedField records a pair of fields for auto-serialization.
type serializedField struct {
	JSONField       string // the exported field name (e.g. "Variants")
	StorageField    string // the underscore field name (e.g. "Variants_")
	JSONFieldIndex  int
	StorageFieldIdx int
}

// Register records type T under the given kind string.
// Must be called from init() or before any ORM operations.
func Register[T any](kind string, opts ...Option[T]) {
	typ := reflect.TypeFor[T]()
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}

	meta := &Meta{
		Kind:       kind,
		Type:       typ,
		Defaults:   make(map[string]string),
		Serialized: make(map[string]string),
	}

	// Parse struct tags for defaults and serialization hints
	parseStructTags(typ, meta)

	// Apply options
	for _, opt := range opts {
		opt.apply(meta)
	}

	models.mu.Lock()
	defer models.mu.Unlock()

	curKind := *models.byKind.Load()
	if existing, ok := curKind[kind]; ok {
		panic(fmt.Sprintf("orm: kind %q already registered by type %v", kind, existing.Type))
	}

	ormdb.Declare(kind, ormdb.Spec{Home: meta.Home, Org: meta.Org, Keep: meta.Indexes,
		Hold: meta.Hold, OrgColumn: meta.OrgColumn, TimeColumn: meta.TimeColumn,
		Dead: meta.Dead, Since: meta.Since, MinAge: meta.MinAge})

	nextKind := maps.Clone(curKind)
	nextKind[kind] = meta
	models.byKind.Store(&nextKind)

	nextType := maps.Clone(*models.byType.Load())
	nextType[typ] = meta
	models.byType.Store(&nextType)
}

// MustLookup returns the metadata for kind or panics.
func MustLookup(kind string) *Meta {
	meta, ok := (*models.byKind.Load())[kind]
	if !ok {
		panic(fmt.Sprintf("orm: kind %q not registered", kind))
	}
	return meta
}

// Lookup returns the metadata for kind.
func Lookup(kind string) (*Meta, bool) {
	meta, ok := (*models.byKind.Load())[kind]
	return meta, ok
}

// LookupType returns the metadata for the given type.
func LookupType(typ reflect.Type) (*Meta, bool) {
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	meta, ok := (*models.byType.Load())[typ]
	return meta, ok
}

// Kinds returns all registered kind strings.
func Kinds() []string {
	cur := *models.byKind.Load()
	kinds := make([]string, 0, len(cur))
	for k := range cur {
		kinds = append(kinds, k)
	}
	return kinds
}

var durationType = reflect.TypeFor[time.Duration]()

func parseDefaultSpec(fieldIdx int, f reflect.StructField, s string) (parsedDefault, bool) {
	d := parsedDefault{fieldIndex: fieldIdx, kind: f.Type.Kind()}
	switch d.kind {
	case reflect.String:
		d.strVal = s
		return d, true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if f.Type == durationType {
			dur, err := time.ParseDuration(s)
			if err != nil {
				return parsedDefault{}, false
			}
			d.isDuration = true
			d.durVal = dur
			return d, true
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return parsedDefault{}, false
		}
		d.intVal = n
		return d, true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return parsedDefault{}, false
		}
		d.uintVal = n
		return d, true
	case reflect.Float32, reflect.Float64:
		n, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return parsedDefault{}, false
		}
		d.floatVal = n
		return d, true
	case reflect.Bool:
		b, err := strconv.ParseBool(s)
		if err != nil {
			return parsedDefault{}, false
		}
		d.boolVal = b
		return d, true
	}
	return parsedDefault{}, false
}

// parseStructTags scans T for orm:"..." tags.
//
// Supported tags:
//   - orm:"default:value"     — sets default value on New()
//   - orm:"serialize"         — marks field for auto Load/Save with its _ sibling
//   - orm:"index"             — the store keeps an index on the field (SQLite:
//     a partial index per kind, db/sqlite_index.go)
//
// Legacy detection: if a field has `datastore:"-"` and a sibling Foo_ exists,
// it is treated as serialized automatically.
func parseStructTags(typ reflect.Type, meta *Meta) {
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}

	// Build a map of field names → index for sibling detection
	numFields := typ.NumField()
	fieldIndexByName := make(map[string]int, numFields)
	for i := range numFields {
		fieldIndexByName[typ.Field(i).Name] = i
	}

	for i := range numFields {
		f := typ.Field(i)

		// Skip unexported
		if !f.IsExported() {
			continue
		}

		// Parse orm tag
		ormTag := f.Tag.Get("orm")
		if ormTag != "" {
			for part := range strings.SplitSeq(ormTag, ",") {
				part = strings.TrimSpace(part)

				if after, ok := strings.CutPrefix(part, "default:"); ok {
					meta.Defaults[f.Name] = after
					if pd, ok := parseDefaultSpec(i, f, after); ok {
						meta.parsedDefaults = append(meta.parsedDefaults, pd)
					}
				}

				if part == "index" {
					if name := jsonName(f); name != "" {
						meta.Indexes = append(meta.Indexes, name)
					}
				}

				if part == "serialize" {
					underscoreName := f.Name + "_"
					if storageIdx, ok := fieldIndexByName[underscoreName]; ok {
						if _, exists := meta.Serialized[f.Name]; !exists {
							meta.Serialized[f.Name] = underscoreName
							meta.serializedFields = append(meta.serializedFields, serializedField{
								JSONField:       f.Name,
								StorageField:    underscoreName,
								JSONFieldIndex:  i,
								StorageFieldIdx: storageIdx,
							})
						}
					}
				}
			}
		}

		// Legacy detection: datastore:"-" + Foo_ sibling
		dsTag := f.Tag.Get("datastore")
		if dsTag == "-" && !strings.HasSuffix(f.Name, "_") {
			underscoreName := f.Name + "_"
			if storageIdx, ok := fieldIndexByName[underscoreName]; ok {
				// Don't overwrite explicit orm:"serialize"
				if _, exists := meta.Serialized[f.Name]; !exists {
					meta.Serialized[f.Name] = underscoreName
					meta.serializedFields = append(meta.serializedFields, serializedField{
						JSONField:       f.Name,
						StorageField:    underscoreName,
						JSONFieldIndex:  i,
						StorageFieldIdx: storageIdx,
					})
				}
			}
		}
	}
}

// jsonName is the key f is stored under in an entity's JSON document, or "" when
// json:"-" keeps it out of the document.
func jsonName(f reflect.StructField) string {
	name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
	switch name {
	case "-":
		return ""
	case "":
		return f.Name
	}
	return name
}

// resetRegistry clears the registry (for testing).
func resetRegistry() {
	models.mu.Lock()
	defer models.mu.Unlock()
	k := make(map[string]*Meta)
	t := make(map[reflect.Type]*Meta)
	models.byKind.Store(&k)
	models.byType.Store(&t)
}
