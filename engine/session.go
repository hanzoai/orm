package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Session provides the xorm-compatible fluent query/mutation API.
type Session struct {
	engine *Engine
	tx     *sql.Tx

	table    string
	alias    string
	wheres   []condition
	joins    []joinClause
	orderBy  []orderClause
	groupBy  []string
	having   string
	cols     []string
	omitCols []string
	allCols  bool
	selectSt string // custom SELECT clause
	limit    int
	offset   int
	pk       any // primary key value (single or PK{})

	rawSQL  string
	rawArgs []any

	ctx context.Context
}

// Context sets the context for this session.
func (s *Session) Context(ctx context.Context) *Session {
	s.ctx = ctx
	return s
}

func (s *Session) getCtx() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}

// Begin starts a transaction.
func (s *Session) Begin() error {
	tx, err := s.engine.db.BeginTx(s.getCtx(), nil)
	if err != nil {
		return err
	}
	s.tx = tx
	return nil
}

// Commit commits the transaction.
func (s *Session) Commit() error {
	if s.tx == nil {
		return errors.New("engine: no transaction to commit")
	}
	return s.tx.Commit()
}

// Rollback rolls back the transaction.
func (s *Session) Rollback() error {
	if s.tx == nil {
		return errors.New("engine: no transaction to rollback")
	}
	return s.tx.Rollback()
}

// Close is a no-op for session (for xorm compatibility).
func (s *Session) Close() {}

// Table sets the table name.
func (s *Session) Table(name any) *Session {
	switch v := name.(type) {
	case string:
		s.table = v
	default:
		// Assume it's a struct — derive table name
		typ := reflect.TypeOf(name)
		if typ.Kind() == reflect.Pointer {
			typ = typ.Elem()
		}
		s.table = s.engine.tableMapper.Obj2Table(typ.Name())
	}
	return s
}

// Alias sets a table alias.
func (s *Session) Alias(alias string) *Session {
	s.alias = alias
	return s
}

// Select sets a custom SELECT clause.
func (s *Session) Select(str string) *Session {
	s.selectSt = str
	return s
}

// Where adds a WHERE condition.
func (s *Session) Where(query string, args ...any) *Session {
	s.wheres = append(s.wheres, condition{query: query, args: args})
	return s
}

// And adds an AND condition.
func (s *Session) And(query string, args ...any) *Session {
	s.wheres = append(s.wheres, condition{query: query, args: args})
	return s
}

// Or adds an OR condition.
func (s *Session) Or(query string, args ...any) *Session {
	s.wheres = append(s.wheres, condition{query: query, args: args, or: true})
	return s
}

// In adds an IN condition.
func (s *Session) In(col string, args ...any) *Session {
	s.wheres = append(s.wheres, buildIn(col, args))
	return s
}

// NotIn adds a NOT IN condition.
func (s *Session) NotIn(col string, args ...any) *Session {
	s.wheres = append(s.wheres, buildNotIn(col, args))
	return s
}

// ID sets the primary key for the query.
func (s *Session) ID(pk any) *Session {
	s.pk = pk
	return s
}

// Desc sets descending ORDER BY.
func (s *Session) Desc(colNames ...string) *Session {
	for _, col := range colNames {
		s.orderBy = append(s.orderBy, orderClause{col: col, desc: true})
	}
	return s
}

// Asc sets ascending ORDER BY.
func (s *Session) Asc(colNames ...string) *Session {
	for _, col := range colNames {
		s.orderBy = append(s.orderBy, orderClause{col: col, desc: false})
	}
	return s
}

// OrderBy sets a raw ORDER BY clause.
func (s *Session) OrderBy(order string) *Session {
	s.orderBy = append(s.orderBy, orderClause{col: order})
	return s
}

// Limit sets the LIMIT and optional OFFSET.
func (s *Session) Limit(limit int, start ...int) *Session {
	s.limit = limit
	if len(start) > 0 {
		s.offset = start[0]
	}
	return s
}

// Cols specifies which columns to include.
func (s *Session) Cols(cols ...string) *Session {
	s.cols = append(s.cols, cols...)
	return s
}

// AllCols includes all columns.
func (s *Session) AllCols() *Session {
	s.allCols = true
	return s
}

// Omit excludes specific columns.
func (s *Session) Omit(cols ...string) *Session {
	s.omitCols = append(s.omitCols, cols...)
	return s
}

// GroupBy sets GROUP BY.
func (s *Session) GroupBy(keys string) *Session {
	s.groupBy = append(s.groupBy, keys)
	return s
}

// Having sets the HAVING clause.
func (s *Session) Having(cond string) *Session {
	s.having = cond
	return s
}

// Join adds a JOIN clause.
func (s *Session) Join(joinType, tableName string, cond string, args ...any) *Session {
	s.joins = append(s.joins, joinClause{
		joinType: joinType,
		table:    tableName,
		cond:     cond,
		args:     args,
	})
	return s
}

// SQL sets a raw SQL query.
func (s *Session) SQL(query string, args ...any) *Session {
	s.rawSQL = query
	s.rawArgs = args
	return s
}

// Prepare is a no-op for compatibility.
func (s *Session) Prepare() *Session {
	return s
}

// Get retrieves a single record into bean. Returns (true, nil) if found.
func (s *Session) Get(bean any) (bool, error) {
	table := s.resolveTable(bean)
	if table == nil {
		return false, fmt.Errorf("engine: cannot resolve table for %T", bean)
	}

	b := acquireBuilder(s.engine.driver)
	defer releaseBuilder(b)

	if s.rawSQL != "" {
		b.WriteString(s.rawSQL)
		b.args = append(b.args, s.rawArgs...)
	} else {
		b.WriteString("SELECT ")
		s.writeSelectCols(b, table)
		b.WriteString(" FROM ")
		b.WriteString(table.quoted(s.engine.driver))

		if s.alias != "" {
			b.WriteString(" AS ")
			b.WriteString(s.alias)
		}

		s.buildJoins(b)

		where := s.buildWhere(table, bean)
		if len(where) > 0 {
			b.WriteString(" WHERE ")
			buildConditions(b, where)
		}

		s.buildOrderBy(b)

		// Always limit to 1 for Get
		b.WriteString(" LIMIT 1")
	}

	row := s.queryRow(b.String(), b.Args()...)

	return s.scanRow(row, bean, table)
}

// Find retrieves multiple records into a slice pointer.
func (s *Session) Find(beans any, conds ...any) error {
	sliceVal := reflect.ValueOf(beans)
	if sliceVal.Kind() != reflect.Pointer || sliceVal.Elem().Kind() != reflect.Slice {
		return errors.New("engine: beans must be a pointer to a slice")
	}

	elemType := sliceVal.Elem().Type().Elem()
	isPtr := elemType.Kind() == reflect.Pointer
	if isPtr {
		elemType = elemType.Elem()
	}

	table := s.resolveTableByType(elemType)
	if table == nil {
		return fmt.Errorf("engine: cannot resolve table for %T", beans)
	}

	// Add conditions from conds parameter
	for _, c := range conds {
		s.addBeanConditions(c, table)
	}

	b := acquireBuilder(s.engine.driver)

	if s.rawSQL != "" {
		b.WriteString(s.rawSQL)
		b.args = append(b.args, s.rawArgs...)
	} else {
		b.WriteString("SELECT ")
		s.writeSelectCols(b, table)
		b.WriteString(" FROM ")
		b.WriteString(table.quoted(s.engine.driver))

		if s.alias != "" {
			b.WriteString(" AS ")
			b.WriteString(s.alias)
		}

		s.buildJoins(b)

		where := s.buildWhereOnly(table)
		if len(where) > 0 {
			b.WriteString(" WHERE ")
			buildConditions(b, where)
		}

		if len(s.groupBy) > 0 {
			b.WriteString(" GROUP BY ")
			for i, g := range s.groupBy {
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteString(g)
			}
			if s.having != "" {
				b.WriteString(" HAVING ")
				b.WriteString(s.having)
			}
		}

		s.buildOrderBy(b)
		s.buildLimitOffset(b)
	}

	rows, err := s.query(b.String(), b.Args()...)
	releaseBuilder(b)
	if err != nil {
		return err
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return err
	}

	// Resolve column -> ColumnMeta mapping and scan buffers once outside the row loop.
	colMetas := make([]*ColumnMeta, len(columns))
	for i, colName := range columns {
		colMetas[i] = table.colByName[colName]
	}
	rawVals := make([]any, len(columns))
	scanDest := make([]any, len(columns))
	for i := range rawVals {
		scanDest[i] = &rawVals[i]
	}

	slice := sliceVal.Elem()
	sliceType := slice.Type()
	for rows.Next() {
		clear(rawVals)
		if err := rows.Scan(scanDest...); err != nil {
			return err
		}

		n := slice.Len()
		if n == slice.Cap() {
			newCap := max(16, n*2)
			if s.limit > 0 && s.limit > newCap && n == 0 {
				newCap = min(s.limit, 1024)
			}
			grown := reflect.MakeSlice(sliceType, n, newCap)
			if n > 0 {
				reflect.Copy(grown, slice)
			}
			slice = grown
		}
		slice = slice.Slice(0, n+1)

		var beanVal reflect.Value
		if isPtr {
			elem := reflect.New(elemType)
			slice.Index(n).Set(elem)
			beanVal = elem.Elem()
		} else {
			beanVal = slice.Index(n)
		}

		for i, col := range colMetas {
			if col == nil {
				continue
			}
			raw := rawVals[i]
			if raw == nil {
				continue
			}
			fv := col.fieldValue(beanVal, true)
			if !fv.IsValid() || !fv.CanSet() {
				continue
			}
			if err := scanValue(raw, fv); err != nil {
				return fmt.Errorf("scan column %s: %w", columns[i], err)
			}
		}
	}

	sliceVal.Elem().Set(slice)
	return rows.Err()
}

// Insert inserts one or more records.
func (s *Session) Insert(beans ...any) (int64, error) {
	var totalAffected int64

	for _, bean := range beans {
		table := s.resolveTable(bean)
		if table == nil {
			return 0, fmt.Errorf("engine: cannot resolve table for %T", bean)
		}

		cols, vals := s.buildInsertValues(bean, table)
		if len(cols) == 0 {
			continue
		}

		b := acquireBuilder(s.engine.driver)
		b.WriteString("INSERT INTO ")
		b.WriteString(table.quoted(s.engine.driver))
		b.WriteString(" (")

		for i, col := range cols {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(col.quoted(s.engine.driver))
		}

		b.WriteString(") VALUES (")
		for i, val := range vals {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteArg(val)
		}
		b.WriteString(")")

		result, err := s.exec(b.String(), b.Args()...)
		releaseBuilder(b)
		if err != nil {
			return totalAffected, err
		}

		affected, _ := result.RowsAffected()
		totalAffected += affected

		// Set auto-generated ID back on the bean
		if id, err := result.LastInsertId(); err == nil && id > 0 {
			s.setAutoID(bean, table, id)
		}
	}

	return totalAffected, nil
}

// Update updates records matching conditions.
func (s *Session) Update(bean any, conds ...any) (int64, error) {
	table := s.resolveTable(bean)
	if table == nil {
		return 0, fmt.Errorf("engine: cannot resolve table for %T", bean)
	}

	// Add conditions from conds parameter
	for _, c := range conds {
		s.addBeanConditions(c, table)
	}

	cols, vals := s.buildUpdateValues(bean, table)
	if len(cols) == 0 {
		return 0, nil
	}

	b := acquireBuilder(s.engine.driver)
	defer releaseBuilder(b)

	b.WriteString("UPDATE ")
	b.WriteString(table.quoted(s.engine.driver))
	b.WriteString(" SET ")

	for i, col := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(col.quoted(s.engine.driver))
		b.WriteString(" = ")
		b.WriteArg(vals[i])
	}

	where := s.buildWhere(table, bean)
	if len(where) > 0 {
		b.WriteString(" WHERE ")
		buildConditions(b, where)
	}

	result, err := s.exec(b.String(), b.Args()...)
	if err != nil {
		return 0, err
	}

	return result.RowsAffected()
}

// Delete deletes records matching conditions.
func (s *Session) Delete(bean any) (int64, error) {
	table := s.resolveTable(bean)
	if table == nil {
		return 0, fmt.Errorf("engine: cannot resolve table for %T", bean)
	}

	b := acquireBuilder(s.engine.driver)
	defer releaseBuilder(b)

	b.WriteString("DELETE FROM ")
	b.WriteString(table.quoted(s.engine.driver))

	where := s.buildWhere(table, bean)
	if len(where) > 0 {
		b.WriteString(" WHERE ")
		buildConditions(b, where)
	}

	result, err := s.exec(b.String(), b.Args()...)
	if err != nil {
		return 0, err
	}

	return result.RowsAffected()
}

// Count counts matching records.
func (s *Session) Count(bean ...any) (int64, error) {
	var table *TableMeta
	if len(bean) > 0 && bean[0] != nil {
		table = s.resolveTable(bean[0])
	}
	if table == nil && s.table != "" {
		table = s.engine.Table(s.table)
		if table == nil {
			table = &TableMeta{Name: s.table}
		}
	}
	if table == nil {
		return 0, errors.New("engine: no table specified for Count")
	}

	b := acquireBuilder(s.engine.driver)
	defer releaseBuilder(b)

	b.WriteString("SELECT COUNT(*) FROM ")
	b.WriteString(table.quoted(s.engine.driver))

	var where []condition
	if len(bean) > 0 && bean[0] != nil {
		where = s.buildWhere(table, bean[0])
	} else {
		where = s.buildWhereOnly(table)
	}

	if len(where) > 0 {
		b.WriteString(" WHERE ")
		buildConditions(b, where)
	}

	var count int64
	row := s.queryRow(b.String(), b.Args()...)
	err := row.Scan(&count)
	return count, err
}

// Exec executes raw SQL.
func (s *Session) Exec(sqlOrArgs ...any) (sql.Result, error) {
	if s.rawSQL != "" {
		return s.exec(s.rawSQL, s.rawArgs...)
	}
	if len(sqlOrArgs) == 0 {
		return nil, errors.New("engine: no SQL to execute")
	}

	sqlStr, ok := sqlOrArgs[0].(string)
	if !ok {
		return nil, errors.New("engine: first argument must be SQL string")
	}

	return s.exec(sqlStr, sqlOrArgs[1:]...)
}

// QueryBytes executes raw SQL and returns []map[string][]byte.
func (s *Session) QueryBytes(sqlOrArgs ...any) ([]map[string][]byte, error) {
	var sqlStr string
	var args []any

	if s.rawSQL != "" {
		sqlStr = s.rawSQL
		args = s.rawArgs
	} else if len(sqlOrArgs) > 0 {
		var ok bool
		sqlStr, ok = sqlOrArgs[0].(string)
		if !ok {
			return nil, errors.New("engine: first argument must be SQL string")
		}
		args = sqlOrArgs[1:]
	}

	rows, err := s.query(sqlStr, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	values := make([]any, len(columns))
	scanDest := make([]any, len(columns))
	for i := range values {
		scanDest[i] = &values[i]
	}

	var results []map[string][]byte
	for rows.Next() {
		clear(values)
		if err := rows.Scan(scanDest...); err != nil {
			return nil, err
		}

		row := make(map[string][]byte, len(columns))
		for i, col := range columns {
			switch v := values[i].(type) {
			case []byte:
				row[col] = v
			case string:
				row[col] = []byte(v)
			case nil:
				row[col] = nil
			case int64:
				row[col] = strconv.AppendInt(nil, v, 10)
			case float64:
				row[col] = strconv.AppendFloat(nil, v, 'g', -1, 64)
			case bool:
				row[col] = strconv.AppendBool(nil, v)
			default:
				row[col] = []byte(fmt.Sprintf("%v", v))
			}
		}
		results = append(results, row)
	}

	return results, rows.Err()
}

// Exist checks if a record exists.
func (s *Session) Exist(bean ...any) (bool, error) {
	var table *TableMeta
	if len(bean) > 0 && bean[0] != nil {
		table = s.resolveTable(bean[0])
	}
	if table == nil && s.table != "" {
		table = s.engine.Table(s.table)
		if table == nil {
			table = &TableMeta{Name: s.table}
		}
	}
	if table == nil {
		return false, errors.New("engine: no table specified for Exist")
	}

	b := acquireBuilder(s.engine.driver)
	defer releaseBuilder(b)

	b.WriteString("SELECT 1 FROM ")
	b.WriteString(table.quoted(s.engine.driver))

	var where []condition
	if len(bean) > 0 && bean[0] != nil {
		where = s.buildWhere(table, bean[0])
	} else {
		where = s.buildWhereOnly(table)
	}

	if len(where) > 0 {
		b.WriteString(" WHERE ")
		buildConditions(b, where)
	}
	b.WriteString(" LIMIT 1")

	row := s.queryRow(b.String(), b.Args()...)
	var dummy int
	err := row.Scan(&dummy)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// --- internal helpers ---

func (s *Session) resolveTable(bean any) *TableMeta {
	if s.table != "" {
		if t := s.engine.Table(s.table); t != nil {
			return t
		}
	}
	return s.engine.tableMeta(bean)
}

func (s *Session) resolveTableByType(typ reflect.Type) *TableMeta {
	if s.table != "" {
		if t := s.engine.Table(s.table); t != nil {
			return t
		}
	}
	return s.engine.tableMetaByType(typ)
}

func (s *Session) writeSelectCols(b *Builder, table *TableMeta) {
	if s.selectSt != "" {
		b.WriteString(s.selectSt)
		return
	}

	if len(s.cols) > 0 {
		for i, c := range s.cols {
			if i > 0 {
				b.WriteString(", ")
			}
			writeQuoteIdent(&b.buf, c, s.engine.driver)
		}
		return
	}

	if len(s.omitCols) > 0 {
		written := 0
		for _, col := range table.Columns {
			if !s.colOmitted(col.Name) {
				if written > 0 {
					b.WriteString(", ")
				}
				b.WriteString(col.quoted(s.engine.driver))
				written++
			}
		}
		if written > 0 {
			return
		}
	}

	b.Append('*')
}

func (s *Session) buildWhere(table *TableMeta, bean any) []condition {
	conds := make([]condition, 0, len(s.wheres)+2)

	// Add PK condition if set
	if s.pk != nil {
		pkConds := s.buildPKCondition(table)
		conds = append(conds, pkConds...)
	}

	// Add explicit WHERE conditions
	conds = append(conds, s.wheres...)

	// Add non-zero bean field conditions for Get (xorm behavior)
	if bean != nil && s.pk == nil && len(s.wheres) == 0 {
		beanConds := s.beanFieldConditions(bean, table)
		conds = append(conds, beanConds...)
	}

	return conds
}

func (s *Session) buildWhereOnly(table *TableMeta) []condition {
	conds := make([]condition, 0, len(s.wheres)+2)

	if s.pk != nil {
		pkConds := s.buildPKCondition(table)
		conds = append(conds, pkConds...)
	}

	conds = append(conds, s.wheres...)
	return conds
}

func (s *Session) buildPKCondition(table *TableMeta) []condition {
	if s.pk == nil {
		return nil
	}

	// Composite PK
	if pk, ok := s.pk.(PK); ok {
		conds := make([]condition, 0, len(table.PrimaryKey))
		for i, pkCol := range table.PrimaryKey {
			if i < len(pk) {
				var q string
				if c := table.colByName[pkCol]; c != nil {
					q = c.eqCond(s.engine.driver)
				} else {
					q = quoteIdent(pkCol, s.engine.driver) + " = ?"
				}
				conds = append(conds, condition{
					query: q,
					args:  []any{pk[i]},
				})
			}
		}
		return conds
	}

	// Single PK
	if len(table.PrimaryKey) > 0 {
		pkCol := table.PrimaryKey[0]
		var q string
		if c := table.colByName[pkCol]; c != nil {
			q = c.eqCond(s.engine.driver)
		} else {
			q = quoteIdent(pkCol, s.engine.driver) + " = ?"
		}
		return []condition{{
			query: q,
			args:  []any{s.pk},
		}}
	}

	// Fallback to "id"
	return []condition{{
		query: quoteIdent("id", s.engine.driver) + " = ?",
		args:  []any{s.pk},
	}}
}

// beanFieldConditions generates WHERE conditions from non-zero struct fields.
// This matches xorm's behavior where Get(&User{Name: "foo"}) generates
// WHERE name = 'foo'.
func (s *Session) beanFieldConditions(bean any, table *TableMeta) []condition {
	val := reflect.ValueOf(bean)
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
	}
	if val.Kind() != reflect.Struct {
		return nil
	}

	var conds []condition
	for _, col := range table.Columns {
		if col.IsPrimaryKey || col.IsCreated || col.IsUpdated {
			continue
		}

		fv := col.fieldValue(val, false)
		if !fv.IsValid() || fv.IsZero() {
			continue
		}

		var v any
		if col.IsJSON {
			data, err := json.Marshal(fv.Interface())
			if err != nil {
				continue
			}
			v = string(data)
		} else {
			v = fv.Interface()
		}

		conds = append(conds, condition{
			query: col.eqCond(s.engine.driver),
			args:  []any{v},
		})
	}

	return conds
}

func (s *Session) addBeanConditions(bean any, table *TableMeta) {
	if bean == nil {
		return
	}

	val := reflect.ValueOf(bean)
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
	}
	if val.Kind() != reflect.Struct {
		return
	}

	for _, col := range table.Columns {
		fv := col.fieldValue(val, false)
		if !fv.IsValid() || fv.IsZero() {
			continue
		}

		var v any
		if col.IsJSON {
			data, err := json.Marshal(fv.Interface())
			if err != nil {
				continue
			}
			v = string(data)
		} else {
			v = fv.Interface()
		}

		s.wheres = append(s.wheres, condition{
			query: col.eqCond(s.engine.driver),
			args:  []any{v},
		})
	}
}

func (s *Session) buildJoins(b *Builder) {
	for _, j := range s.joins {
		b.Append(' ')
		b.WriteString(strings.ToUpper(j.joinType))
		b.WriteString(" JOIN ")
		b.WriteString(j.table)
		b.WriteString(" ON ")
		if b.driver == "postgres" {
			writeReplacePlaceholders(&b.buf, j.cond, &b.pcount)
		} else {
			b.WriteString(j.cond)
		}
		b.args = append(b.args, j.args...)
	}
}

func (s *Session) buildOrderBy(b *Builder) {
	if len(s.orderBy) == 0 {
		return
	}
	b.WriteString(" ORDER BY ")
	for i, o := range s.orderBy {
		if i > 0 {
			b.WriteString(", ")
		}
		// If it contains spaces, it's a raw expression
		if strings.IndexByte(o.col, ' ') >= 0 {
			b.WriteString(o.col)
		} else {
			writeQuoteIdent(&b.buf, o.col, s.engine.driver)
			if o.desc {
				b.WriteString(" DESC")
			} else {
				b.WriteString(" ASC")
			}
		}
	}
}

func (s *Session) buildLimitOffset(b *Builder) {
	var tmp [20]byte
	if s.limit > 0 {
		b.WriteString(" LIMIT ")
		b.buf.Write(strconv.AppendInt(tmp[:0], int64(s.limit), 10))
	}
	if s.offset > 0 {
		b.WriteString(" OFFSET ")
		b.buf.Write(strconv.AppendInt(tmp[:0], int64(s.offset), 10))
	}
}

func (s *Session) buildInsertValues(bean any, table *TableMeta) ([]*ColumnMeta, []any) {
	val := reflect.ValueOf(bean)
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
	}

	cols := make([]*ColumnMeta, 0, len(table.Columns))
	vals := make([]any, 0, len(table.Columns))
	var now time.Time

	for _, col := range table.Columns {
		if col.IsAutoIncr {
			continue
		}

		fv := col.fieldValue(val, false)
		if !fv.IsValid() {
			continue
		}

		// Handle specific column logic
		if col.IsCreated || col.IsUpdated {
			if now.IsZero() {
				now = time.Now()
			}
			cols = append(cols, col)
			vals = append(vals, now)
			continue
		}

		if col.IsVersion {
			cols = append(cols, col)
			vals = append(vals, 1)
			continue
		}

		// Skip zero values unless allCols or explicitly included
		if !s.allCols && len(s.cols) == 0 && fv.IsZero() {
			continue
		}

		// Check if this column is in the cols list
		if len(s.cols) > 0 && !s.colIncluded(col.Name) {
			continue
		}

		// Check omitted columns
		if s.colOmitted(col.Name) {
			continue
		}

		if col.IsJSON {
			data, err := json.Marshal(fv.Interface())
			if err != nil {
				continue
			}
			cols = append(cols, col)
			vals = append(vals, string(data))
		} else {
			cols = append(cols, col)
			vals = append(vals, fv.Interface())
		}
	}

	return cols, vals
}

func (s *Session) buildUpdateValues(bean any, table *TableMeta) ([]*ColumnMeta, []any) {
	val := reflect.ValueOf(bean)
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
	}

	cols := make([]*ColumnMeta, 0, len(table.Columns))
	vals := make([]any, 0, len(table.Columns))

	for _, col := range table.Columns {
		if col.IsPrimaryKey {
			continue
		}

		fv := col.fieldValue(val, false)
		if !fv.IsValid() {
			continue
		}

		if col.IsUpdated {
			cols = append(cols, col)
			vals = append(vals, time.Now())
			continue
		}

		if col.IsCreated {
			continue
		}

		if col.IsVersion {
			cols = append(cols, col)
			vals = append(vals, fv.Interface().(int)+1)
			continue
		}

		// Without allCols, skip zero values
		if !s.allCols && len(s.cols) == 0 && fv.IsZero() {
			continue
		}

		if len(s.cols) > 0 && !s.colIncluded(col.Name) {
			continue
		}

		if s.colOmitted(col.Name) {
			continue
		}

		if col.IsJSON {
			data, err := json.Marshal(fv.Interface())
			if err != nil {
				continue
			}
			cols = append(cols, col)
			vals = append(vals, string(data))
		} else {
			cols = append(cols, col)
			vals = append(vals, fv.Interface())
		}
	}

	return cols, vals
}

func (s *Session) colIncluded(name string) bool {
	return slices.Contains(s.cols, name)
}

func (s *Session) colOmitted(name string) bool {
	return slices.Contains(s.omitCols, name)
}

func (s *Session) setAutoID(bean any, table *TableMeta, id int64) {
	val := reflect.ValueOf(bean)
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
	}

	for _, col := range table.Columns {
		if col.IsPrimaryKey || col.IsAutoIncr {
			fv := col.fieldValue(val, true)
			if fv.IsValid() && fv.CanSet() {
				switch fv.Kind() {
				case reflect.Int, reflect.Int64, reflect.Int32:
					fv.SetInt(id)
				}
			}
			break
		}
	}
}

func (s *Session) scanRow(row *sql.Row, bean any, table *TableMeta) (bool, error) {
	if s.rawSQL != "" || s.selectSt != "" {
		return s.scanRowDynamic(row, bean)
	}

	n := len(table.Columns)
	rawVals := make([]any, n)
	scanDest := make([]any, n)
	for i := range rawVals {
		scanDest[i] = &rawVals[i]
	}

	err := row.Scan(scanDest...)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	beanVal := reflect.ValueOf(bean)
	if beanVal.Kind() == reflect.Pointer {
		beanVal = beanVal.Elem()
	}

	for i, col := range table.Columns {
		raw := rawVals[i]
		if raw == nil {
			continue
		}
		fv := col.fieldValue(beanVal, true)
		if !fv.IsValid() || !fv.CanSet() {
			continue
		}
		scanValue(raw, fv)
	}
	return true, nil
}

func (s *Session) scanRowDynamic(row *sql.Row, bean any) (bool, error) {
	// For raw SQL, scan all columns dynamically
	val := reflect.ValueOf(bean)
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
	}

	// We need to know columns; for single row we can try scanning into interface
	var rawBytes []byte
	err := row.Scan(&rawBytes)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	if err := json.Unmarshal(rawBytes, bean); err != nil {
		return false, err
	}
	return true, nil
}

// exec delegates to tx or db.
func (s *Session) exec(query string, args ...any) (sql.Result, error) {
	if s.engine.driver == "postgres" {
		query = convertToPostgres(query)
	}
	args = normalizeArgs(args)
	if s.tx != nil {
		return s.tx.ExecContext(s.getCtx(), query, args...)
	}
	return s.engine.db.ExecContext(s.getCtx(), query, args...)
}

// query delegates to tx or db.
func (s *Session) query(query string, args ...any) (*sql.Rows, error) {
	if s.engine.driver == "postgres" {
		query = convertToPostgres(query)
	}
	args = normalizeArgs(args)
	if s.tx != nil {
		return s.tx.QueryContext(s.getCtx(), query, args...)
	}
	return s.engine.db.QueryContext(s.getCtx(), query, args...)
}

// queryRow delegates to tx or db.
func (s *Session) queryRow(query string, args ...any) *sql.Row {
	if s.engine.driver == "postgres" {
		query = convertToPostgres(query)
	}
	args = normalizeArgs(args)
	if s.tx != nil {
		return s.tx.QueryRowContext(s.getCtx(), query, args...)
	}
	return s.engine.db.QueryRowContext(s.getCtx(), query, args...)
}

// normalizeArgs canonicalizes bound arguments before they reach the driver.
// A time.Time is pinned to UTC RFC3339Nano text: this strips the monotonic
// clock reading that time.Now carries — which the driver would otherwise
// stringify via %v into an unparseable "2006-01-02 15:04:05 -0700 MST m=+…"
// value — and fixes one stored representation that scanTime reads back. Every
// other argument passes through untouched. Applied at this single boundary so
// there is one and only one place Go values become DB args.
func normalizeArgs(args []any) []any {
	for i, a := range args {
		switch v := a.(type) {
		case time.Time:
			args[i] = v.UTC().Format(time.RFC3339Nano)
		case *time.Time:
			if v != nil {
				args[i] = v.UTC().Format(time.RFC3339Nano)
			}
		}
	}
	return args
}

// convertToPostgres converts ? placeholders to $N for PostgreSQL
// when they haven't already been converted by the Builder.
func convertToPostgres(query string) string {
	if strings.IndexByte(query, '?') < 0 {
		return query
	}

	var result strings.Builder
	result.Grow(len(query) + 16)
	n := 0
	writeReplacePlaceholders(&result, query, &n)
	return result.String()
}
