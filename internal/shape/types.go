package shape

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Definition struct {
	Schema           string            `json:"schema"`
	Table            string            `json:"table"`
	Where            string            `json:"where,omitempty"`
	Params           map[string]string `json:"params,omitempty"`
	Columns          []string          `json:"columns,omitempty"`
	QueryableColumns []string          `json:"queryable_columns,omitempty"`
	Replica          string            `json:"replica,omitempty"`
	Log              string            `json:"log,omitempty"`
}

func (d Definition) Canonical() string {
	encoded, _ := json.Marshal(d)
	return string(encoded)
}

type Column struct {
	Name       string
	Type       string
	NotNull    bool
	PKPosition *int
	TypeMod    int32
}

type TableInfo struct {
	Columns    []Column
	PrimaryKey []string
}

func (t TableInfo) SchemaMap(included []string) map[string]map[string]any {
	wanted := make(map[string]bool, len(included))
	for _, name := range included {
		wanted[name] = true
	}
	result := make(map[string]map[string]any)
	for _, column := range t.Columns {
		if len(wanted) > 0 && !wanted[column.Name] {
			continue
		}
		entry := map[string]any{"type": column.Type}
		if column.NotNull {
			entry["not_null"] = true
		}
		if column.PKPosition != nil {
			entry["pk_index"] = *column.PKPosition
		}
		if column.TypeMod >= 0 {
			entry["type_mod"] = column.TypeMod
		}
		result[column.Name] = entry
	}
	return result
}

type Row map[string]*string

func (r Row) JSONValue() map[string]any {
	result := make(map[string]any, len(r))
	for key, value := range r {
		if value == nil {
			result[key] = nil
		} else {
			result[key] = *value
		}
	}
	return result
}

type Snapshot struct {
	Rows     []Row
	Table    TableInfo
	StartLSN uint64
}

type Subset struct {
	Where   string
	Params  map[string]string
	OrderBy string
	Limit   *int
	Offset  *int
}

type SnapshotMetadata struct {
	XMin         string   `json:"xmin"`
	XMax         string   `json:"xmax"`
	XIPList      []string `json:"xip_list"`
	SnapshotMark int32    `json:"snapshot_mark"`
	DatabaseLSN  string   `json:"database_lsn"`
}

type SubsetSnapshot struct {
	Metadata SnapshotMetadata `json:"metadata"`
	Rows     []Row            `json:"-"`
	Table    TableInfo        `json:"-"`
}

type Source interface {
	Snapshot(context.Context, Definition) (Snapshot, error)
	Lookup(context.Context, Definition, TableInfo, Row) (Row, bool, error)
}

type SubsetSource interface {
	QuerySubset(context.Context, Definition, Subset) (SubsetSnapshot, error)
}

type Offset struct {
	TX  uint64
	Op  uint64
	Inf bool
}

var BeforeAll = Offset{}

func ParseOffset(value string) (Offset, bool, error) {
	if value == "-1" {
		return BeforeAll, false, nil
	}
	if value == "now" {
		return Offset{}, true, nil
	}
	parts := strings.Split(value, "_")
	if len(parts) != 2 {
		return Offset{}, false, errors.New("has invalid format")
	}
	tx, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return Offset{}, false, errors.New("has invalid format")
	}
	if parts[1] == "inf" {
		return Offset{TX: tx, Inf: true}, false, nil
	}
	op, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return Offset{}, false, errors.New("has invalid format")
	}
	return Offset{TX: tx, Op: op}, false, nil
}

func (o Offset) String() string {
	if o.Inf {
		return fmt.Sprintf("%d_inf", o.TX)
	}
	return fmt.Sprintf("%d_%d", o.TX, o.Op)
}

func (o Offset) After(other Offset) bool {
	if o.TX != other.TX {
		return o.TX > other.TX
	}
	if o.Inf != other.Inf {
		return o.Inf
	}
	return o.Op > other.Op
}

type Item struct {
	Offset   Offset         `json:"-"`
	Key      string         `json:"key,omitempty"`
	Value    map[string]any `json:"value,omitempty"`
	OldValue map[string]any `json:"old_value,omitempty"`
	Headers  map[string]any `json:"headers"`
}

func Control(name string) Item {
	return Item{Headers: map[string]any{"control": name}}
}

type Change struct {
	Schema string
	Table  string
	TXID   uint32
	LSN    uint64
	Op     uint64
	Old    Row
	New    Row
}

type State struct {
	Handle     string
	Definition Definition
	Table      TableInfo

	mu         sync.RWMutex
	rows       map[string]Row
	log        []Item
	latest     Offset
	notify     chan struct{}
	maxEntries int
}

func newState(definition Definition, snapshot Snapshot, maxEntries int) (*State, error) {
	handleBytes := make([]byte, 16)
	if _, err := rand.Read(handleBytes); err != nil {
		return nil, err
	}
	state := &State{
		Handle: handleFromBytes(handleBytes), Definition: definition, Table: snapshot.Table,
		rows: make(map[string]Row), latest: Offset{}, notify: make(chan struct{}), maxEntries: maxEntries,
	}
	for _, row := range snapshot.Rows {
		state.rows[BuildKey(definition.Schema, definition.Table, row, snapshot.Table.PrimaryKey)] = cloneRow(row)
	}
	return state, nil
}

func handleFromBytes(value []byte) string {
	encoded := hex.EncodeToString(value)
	return encoded[0:8] + "-" + encoded[8:12] + "-" + encoded[12:16] + "-" + encoded[16:20] + "-" + encoded[20:]
}

func (s *State) SnapshotItems() []Item {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.Definition.Log == "changes_only" {
		return []Item{Control("snapshot-end")}
	}
	keys := make([]string, 0, len(s.rows))
	for key := range s.rows {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	items := make([]Item, 0, len(keys)+1)
	for _, key := range keys {
		items = append(items, Item{Key: key, Value: s.rows[key].JSONValue(), Headers: map[string]any{"operation": "insert"}})
	}
	return append(items, Control("snapshot-end"))
}

// reconcile replaces the materialized result with a transaction-consistent
// PostgreSQL snapshot and emits the minimal row-level diff. This deliberately
// favors SQL semantic correctness (including nested subqueries) over the
// reference service's indexed incremental plan.
func (s *State) reconcile(snapshot Snapshot, txid uint32, lsn uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	next := make(map[string]Row, len(snapshot.Rows))
	for _, row := range snapshot.Rows {
		next[BuildKey(s.Definition.Schema, s.Definition.Table, row, snapshot.Table.PrimaryKey)] = cloneRow(row)
	}
	keys := make([]string, 0, len(s.rows)+len(next))
	seen := make(map[string]bool, len(s.rows)+len(next))
	for key := range s.rows {
		seen[key] = true
		keys = append(keys, key)
	}
	for key := range next {
		if !seen[key] {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)

	op := uint64(0)
	for _, key := range keys {
		oldRow, oldOK := s.rows[key]
		newRow, newOK := next[key]
		if oldOK && newOK && rowsEqual(oldRow, newRow) {
			continue
		}
		headers := map[string]any{
			"txids": []uint32{txid}, "relation": []string{s.Definition.Schema, s.Definition.Table},
			"lsn": strconv.FormatUint(lsn, 10), "op_position": op,
		}
		item := Item{Offset: Offset{TX: lsn, Op: op}, Key: key, Headers: headers}
		switch {
		case !oldOK && newOK:
			headers["operation"] = "insert"
			item.Value = newRow.JSONValue()
		case oldOK && !newOK:
			headers["operation"] = "delete"
			item.Value = deleteValue(oldRow, s.Table.PrimaryKey, s.Definition.Replica)
		case oldOK && newOK:
			headers["operation"] = "update"
			item.Value = newRow.JSONValue()
			if s.Definition.Replica == "full" {
				item.OldValue = oldRow.JSONValue()
			}
		}
		s.appendLocked(item)
		if oldOK && newOK {
			op += 2
		} else {
			op++
		}
	}
	if op == 0 {
		return
	}
	s.rows = next
	s.Table = snapshot.Table
	s.log[len(s.log)-1].Headers["last"] = true
	s.signalLocked()
}

func (s *State) markLast(lsn uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.log) == 0 || s.log[len(s.log)-1].Offset.TX != lsn {
		return
	}
	s.log[len(s.log)-1].Headers["last"] = true
}

func (s *State) replaceSnapshot(snapshot Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows = make(map[string]Row, len(snapshot.Rows))
	for _, row := range snapshot.Rows {
		s.rows[BuildKey(s.Definition.Schema, s.Definition.Table, row, snapshot.Table.PrimaryKey)] = cloneRow(row)
	}
	s.Table = snapshot.Table
}

func (s *State) EntriesAfter(offset Offset) ([]Item, Offset, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	items := make([]Item, 0)
	for _, item := range s.log {
		if item.Offset.After(offset) {
			items = append(items, item)
		}
	}
	return items, s.latest, len(items) == 0
}

func (s *State) Latest() Offset {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.latest
}

func (s *State) Wait(ctx context.Context, since Offset, timeout time.Duration) {
	s.mu.RLock()
	if s.latest.After(since) {
		s.mu.RUnlock()
		return
	}
	notify := s.notify
	s.mu.RUnlock()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	case <-notify:
	}
}

func (s *State) apply(old Row, current Row, found bool, change Change) {
	s.mu.Lock()
	defer s.mu.Unlock()
	oldKey := ""
	if old != nil {
		oldKey = BuildKey(s.Definition.Schema, s.Definition.Table, old, s.Table.PrimaryKey)
	}
	newKey := ""
	if found {
		newKey = BuildKey(s.Definition.Schema, s.Definition.Table, current, s.Table.PrimaryKey)
	}
	existing, existed := s.rows[oldKey]
	if !existed && newKey != oldKey {
		existing, existed = s.rows[newKey]
		if existed && oldKey == "" {
			oldKey = newKey
		}
	}
	if !existed && !found {
		return
	}
	offset := Offset{TX: change.LSN, Op: change.Op}
	headers := map[string]any{
		"txids": []uint32{change.TXID}, "relation": []string{change.Schema, change.Table},
		"lsn": strconv.FormatUint(change.LSN, 10), "op_position": change.Op,
	}
	var item Item
	switch {
	case !existed && found:
		headers["operation"] = "insert"
		item = Item{Offset: offset, Key: newKey, Value: current.JSONValue(), Headers: headers}
		s.rows[newKey] = cloneRow(current)
	case existed && !found:
		headers["operation"] = "delete"
		item = Item{Offset: offset, Key: oldKey, Value: deleteValue(existing, s.Table.PrimaryKey, s.Definition.Replica), Headers: headers}
		delete(s.rows, oldKey)
	case existed && found && rowsEqual(existing, current) && oldKey == newKey:
		return
	case existed && found && oldKey != newKey:
		deleteHeaders := cloneMap(headers)
		deleteHeaders["operation"] = "delete"
		deleteHeaders["key_change_to"] = newKey
		s.appendLocked(Item{Offset: offset, Key: oldKey, Value: deleteValue(existing, s.Table.PrimaryKey, s.Definition.Replica), Headers: deleteHeaders})
		change.Op++
		offset.Op++
		headers["operation"] = "insert"
		headers["key_change_from"] = oldKey
		item = Item{Offset: offset, Key: newKey, Value: current.JSONValue(), Headers: headers}
		delete(s.rows, oldKey)
		s.rows[newKey] = cloneRow(current)
	default:
		headers["operation"] = "update"
		item = Item{Offset: offset, Key: newKey, Value: current.JSONValue(), Headers: headers}
		if s.Definition.Replica == "full" {
			item.OldValue = existing.JSONValue()
		}
		s.rows[newKey] = cloneRow(current)
	}
	s.appendLocked(item)
	s.signalLocked()
}

func (s *State) appendLocked(item Item) {
	s.log = append(s.log, item)
	s.latest = item.Offset
	if overflow := len(s.log) - s.maxEntries; overflow > 0 {
		copy(s.log, s.log[overflow:])
		s.log = s.log[:s.maxEntries]
	}
}

func (s *State) signalLocked() {
	close(s.notify)
	s.notify = make(chan struct{})
}

func deleteValue(row Row, primaryKey []string, replica string) map[string]any {
	if replica == "full" || len(primaryKey) == 0 {
		return row.JSONValue()
	}
	value := make(map[string]any, len(primaryKey))
	for _, column := range primaryKey {
		if row[column] == nil {
			value[column] = nil
		} else {
			value[column] = *row[column]
		}
	}
	return value
}

func BuildKey(schema, table string, row Row, primaryKey []string) string {
	columns := primaryKey
	if len(columns) == 0 {
		columns = make([]string, 0, len(row))
		for name := range row {
			columns = append(columns, name)
		}
		sort.Strings(columns)
	}
	parts := []string{`"` + escapeRelation(schema) + `"."` + escapeRelation(table) + `"`}
	for _, name := range columns {
		value := row[name]
		if value == nil {
			parts = append(parts, "_")
		} else {
			parts = append(parts, `"`+strings.ReplaceAll(*value, "/", "//")+`"`)
		}
	}
	return strings.Join(parts, "/")
}

func escapeRelation(value string) string {
	return strings.ReplaceAll(strings.ReplaceAll(value, "/", "//"), ".", "..")
}

func cloneRow(row Row) Row {
	result := make(Row, len(row))
	for key, value := range row {
		if value == nil {
			result[key] = nil
		} else {
			copyValue := *value
			result[key] = &copyValue
		}
	}
	return result
}

func cloneMap(value map[string]any) map[string]any {
	result := make(map[string]any, len(value))
	for key, item := range value {
		result[key] = item
	}
	return result
}

func rowsEqual(left, right Row) bool {
	if len(left) != len(right) {
		return false
	}
	for key, lv := range left {
		rv, ok := right[key]
		if !ok || lv == nil && rv != nil || lv != nil && rv == nil || lv != nil && *lv != *rv {
			return false
		}
	}
	return true
}

type Manager struct {
	source     Source
	maxEntries int

	mu           sync.RWMutex
	byHandle     map[string]*State
	byDef        map[string]*State
	history      []Change
	historyFloor uint64
}

func NewManager(source Source, maxEntries int) *Manager {
	return &Manager{source: source, maxEntries: maxEntries, byHandle: make(map[string]*State), byDef: make(map[string]*State)}
}

func (m *Manager) GetOrCreate(ctx context.Context, definition Definition) (*State, bool, error) {
	canonical := definition.Canonical()
	m.mu.RLock()
	state := m.byDef[canonical]
	m.mu.RUnlock()
	if state != nil {
		return state, false, nil
	}
	snapshot, err := m.source.Snapshot(ctx, definition)
	if err != nil {
		return nil, false, err
	}
	created, err := newState(definition, snapshot, m.maxEntries)
	if err != nil {
		return nil, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if state = m.byDef[canonical]; state != nil {
		return state, false, nil
	}
	m.byDef[canonical] = created
	m.byHandle[created.Handle] = created
	if m.historyFloor > snapshot.StartLSN {
		delete(m.byDef, canonical)
		delete(m.byHandle, created.Handle)
		return nil, false, errors.New("replication history gap while creating shape; retry the snapshot")
	}
	needsRefresh := false
	if definitionHasSubquery(definition) {
		for _, change := range m.history {
			if change.LSN > snapshot.StartLSN {
				needsRefresh = true
				break
			}
		}
	}
	if needsRefresh {
		refreshed, err := m.source.Snapshot(ctx, definition)
		if err != nil {
			delete(m.byDef, canonical)
			delete(m.byHandle, created.Handle)
			return nil, false, fmt.Errorf("refresh shape after snapshot race: %w", err)
		}
		created.replaceSnapshot(refreshed)
	} else {
		for _, change := range m.history {
			if change.LSN <= snapshot.StartLSN || change.Schema != definition.Schema || change.Table != definition.Table {
				continue
			}
			lookup := change.New
			if lookup == nil {
				lookup = change.Old
			}
			current, found, err := m.source.Lookup(ctx, definition, created.Table, lookup)
			if err != nil {
				delete(m.byDef, canonical)
				delete(m.byHandle, created.Handle)
				return nil, false, fmt.Errorf("replay change into new shape: %w", err)
			}
			created.apply(change.Old, current, found, change)
		}
	}
	return created, true, nil
}

func (m *Manager) QuerySubset(ctx context.Context, definition Definition, subset Subset) (SubsetSnapshot, error) {
	source, ok := m.source.(SubsetSource)
	if !ok {
		return SubsetSnapshot{}, errors.New("shape source does not support subset snapshots")
	}
	return source.QuerySubset(ctx, definition, subset)
}

func (m *Manager) Get(handle string) (*State, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	state, ok := m.byHandle[handle]
	return state, ok
}

func (m *Manager) Delete(handle string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	state, ok := m.byHandle[handle]
	if !ok {
		return false
	}
	delete(m.byHandle, handle)
	delete(m.byDef, state.Definition.Canonical())
	return true
}

func (m *Manager) InvalidateRelation(schemaName, tableName string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for handle, state := range m.byHandle {
		if state.Definition.Schema != schemaName || state.Definition.Table != tableName {
			continue
		}
		delete(m.byHandle, handle)
		delete(m.byDef, state.Definition.Canonical())
	}
}

func (m *Manager) Apply(ctx context.Context, change Change) error {
	return m.ApplyTransaction(ctx, []Change{change})
}

// ApplyTransaction refreshes every active materialization once after commit.
// PostgreSQL remains the authority for filters and subqueries, so changes to
// any dependency table are reflected without attempting to parse SQL in Go.
func (m *Manager) ApplyTransaction(ctx context.Context, changes []Change) error {
	if len(changes) == 0 {
		return nil
	}
	m.mu.Lock()
	m.history = append(m.history, changes...)
	if overflow := len(m.history) - m.maxEntries; overflow > 0 {
		m.historyFloor = m.history[overflow-1].LSN
		copy(m.history, m.history[overflow:])
		m.history = m.history[:m.maxEntries]
	}
	states := make([]*State, 0)
	for _, state := range m.byHandle {
		states = append(states, state)
	}
	m.mu.Unlock()
	var errs []error
	for _, state := range states {
		if definitionHasSubquery(state.Definition) {
			refreshed, err := m.source.Snapshot(ctx, state.Definition)
			if err != nil {
				errs = append(errs, fmt.Errorf("refresh shape %s: %w", state.Handle, err))
				continue
			}
			last := changes[len(changes)-1]
			state.reconcile(refreshed, last.TXID, last.LSN)
			continue
		}
		for _, change := range changes {
			if change.Schema != state.Definition.Schema || change.Table != state.Definition.Table {
				continue
			}
			lookup := change.New
			if lookup == nil {
				lookup = change.Old
			}
			current, found, err := m.source.Lookup(ctx, state.Definition, state.Table, lookup)
			if err != nil {
				errs = append(errs, fmt.Errorf("refresh shape %s: %w", state.Handle, err))
				continue
			}
			state.apply(change.Old, current, found, change)
		}
		state.markLast(changes[len(changes)-1].LSN)
	}
	return errors.Join(errs...)
}

func definitionHasSubquery(definition Definition) bool {
	return strings.Contains(strings.ToLower(definition.Where), "select")
}
