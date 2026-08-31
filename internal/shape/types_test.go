package shape

import (
	"context"
	"testing"
)

func TestOffsetRoundTrip(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"0_0", "11_13", "0_inf"} {
		offset, now, err := ParseOffset(value)
		if err != nil || now {
			t.Fatalf("ParseOffset(%q) = %v, %v, %v", value, offset, now, err)
		}
		if got := offset.String(); got != value {
			t.Fatalf("round trip = %q, want %q", got, value)
		}
	}
	if _, now, err := ParseOffset("now"); err != nil || !now {
		t.Fatalf("ParseOffset(now) now=%v err=%v", now, err)
	}
	if _, _, err := ParseOffset("1_2_3"); err == nil {
		t.Fatal("expected malformed offset to fail")
	}
}

func TestBuildKeyMatchesElectricContract(t *testing.T) {
	t.Parallel()
	stringValue := func(value string) *string { return &value }
	tests := []struct {
		name, schema, table string
		row                 Row
		pk                  []string
		want                string
	}{
		{"pk order", "hello", "world", Row{"c": stringValue("d"), "a": stringValue("b")}, []string{"a", "c"}, `"hello"."world"/"b"/"d"`},
		{"slash escaping", "hello", "world", Row{"a": stringValue("test/test")}, []string{"a"}, `"hello"."world"/"test//test"`},
		{"no pk", "hello", "world", Row{"a": stringValue("1"), "b": nil, "c": stringValue("2")}, nil, `"hello"."world"/"1"/_/"2"`},
		{"relation escaping", `a.b`, `c/d`, Row{"a": stringValue("")}, []string{"a"}, `"a..b"."c//d"/""`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := BuildKey(test.schema, test.table, test.row, test.pk); got != test.want {
				t.Fatalf("BuildKey() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestOffsetOrdering(t *testing.T) {
	t.Parallel()
	if !(Offset{TX: 11, Op: 0}).After(Offset{TX: 10, Op: 99}) {
		t.Fatal("later transaction must compare after earlier transaction")
	}
	if !(Offset{TX: 10, Inf: true}).After(Offset{TX: 10, Op: 99}) {
		t.Fatal("infinite operation must compare after finite operation")
	}
}

type replaySource struct {
	snapshot Snapshot
	current  Row
}

func (s *replaySource) Snapshot(context.Context, Definition) (Snapshot, error) {
	return s.snapshot, nil
}
func (s *replaySource) Lookup(context.Context, Definition, TableInfo, Row) (Row, bool, error) {
	return s.current, s.current != nil, nil
}

func TestManagerReplaysChangesAfterSnapshotLSN(t *testing.T) {
	t.Parallel()
	id, before, after := "1", "before", "after"
	table := TableInfo{Columns: []Column{{Name: "id"}, {Name: "value"}}, PrimaryKey: []string{"id"}}
	source := &replaySource{snapshot: Snapshot{Rows: []Row{{"id": &id, "value": &before}}, Table: table, StartLSN: 5}, current: Row{"id": &id, "value": &after}}
	manager := NewManager(source, 10)
	change := Change{Schema: "public", Table: "items", TXID: 1, LSN: 10, New: source.current}
	if err := manager.Apply(context.Background(), change); err != nil {
		t.Fatal(err)
	}
	state, _, err := manager.GetOrCreate(context.Background(), Definition{Schema: "public", Table: "items", Replica: "default"})
	if err != nil {
		t.Fatal(err)
	}
	items, latest, empty := state.EntriesAfter(Offset{})
	if empty || latest != (Offset{TX: 10}) || len(items) != 1 || items[0].Value["value"] != after {
		t.Fatalf("replayed entries = %#v, latest=%v, empty=%v", items, latest, empty)
	}
	manager.InvalidateRelation("public", "items")
	if _, ok := manager.Get(state.Handle); ok {
		t.Fatal("shape was not invalidated")
	}
}

type subquerySource struct{ snapshot Snapshot }

func (s *subquerySource) Snapshot(context.Context, Definition) (Snapshot, error) {
	return s.snapshot, nil
}
func (s *subquerySource) Lookup(context.Context, Definition, TableInfo, Row) (Row, bool, error) {
	return nil, false, nil
}

func TestDependencyChangeReconcilesSubqueryShape(t *testing.T) {
	id, value := "1", "visible"
	table := TableInfo{Columns: []Column{{Name: "id"}, {Name: "value"}}, PrimaryKey: []string{"id"}}
	source := &subquerySource{snapshot: Snapshot{Rows: nil, Table: table}}
	manager := NewManager(source, 10)
	state, _, err := manager.GetOrCreate(context.Background(), Definition{
		Schema: "public", Table: "child", Replica: "default",
		Where: "parent_id IN (SELECT id FROM parent WHERE enabled)",
	})
	if err != nil {
		t.Fatal(err)
	}
	source.snapshot = Snapshot{Rows: []Row{{"id": &id, "value": &value}}, Table: table}
	if err := manager.ApplyTransaction(context.Background(), []Change{{Schema: "public", Table: "parent", TXID: 7, LSN: 20}}); err != nil {
		t.Fatal(err)
	}
	items, latest, empty := state.EntriesAfter(BeforeAll)
	if empty || latest != (Offset{TX: 20, Op: 0}) || len(items) != 1 || items[0].Headers["last"] != true {
		t.Fatalf("items=%#v latest=%v empty=%v", items, latest, empty)
	}
}
