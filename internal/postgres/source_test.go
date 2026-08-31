package postgres

import (
	"reflect"
	"testing"

	"github.com/electric-sql/electric-sync-go/internal/shape"
)

func TestShiftPlaceholdersSkipsQuotedText(t *testing.T) {
	input := `name = '$1' AND id = $1 AND note = "column$2" AND body = $$ $8 $$ -- $3
AND value = $2`
	want := `name = '$1' AND id = $4 AND note = "column$2" AND body = $$ $8 $$ -- $3
AND value = $5`
	if got := shiftPlaceholders(input, 3); got != want {
		t.Fatalf("shiftPlaceholders() = %q, want %q", got, want)
	}
}

func TestContainsSQLTokenIgnoresQuotedSelect(t *testing.T) {
	if containsSQLToken(`value = 'select' AND note = $$ SELECT $$`, "select") {
		t.Fatal("quoted SELECT must not be treated as a subquery")
	}
	if !containsSQLToken(`id IN (SELECT id FROM parent)`, "select") {
		t.Fatal("subquery SELECT was not detected")
	}
}

func TestSubsetSQLCombinesBaseAndSubsetParameters(t *testing.T) {
	limit, offset := 5, 2
	definition := shape.Definition{
		Schema: "public", Table: "users", Where: "tenant_id = $1", Params: map[string]string{"1": "7"},
		Columns: []string{"id", "name"}, QueryableColumns: []string{"id", "name", "score"},
	}
	table := shape.TableInfo{Columns: []shape.Column{{Name: "id"}, {Name: "name"}, {Name: "score"}}, PrimaryKey: []string{"id"}}
	query, args, err := subsetSQL(definition, shape.Subset{
		Where: "score > $1", Params: map[string]string{"1": "10"}, OrderBy: "score DESC", Limit: &limit, Offset: &offset,
	}, []string{"id", "name"}, table)
	if err != nil {
		t.Fatal(err)
	}
	want := `SELECT "id"::text, "name"::text FROM (SELECT "id", "name", "score" FROM (SELECT "id", "name", "score" FROM "public"."users" WHERE (tenant_id = $1)) AS electric_subset WHERE (score > $2) ORDER BY score DESC LIMIT 5 OFFSET 2) AS electric_subset_result`
	if query != want || !reflect.DeepEqual(args, []any{"7", "10"}) {
		t.Fatalf("query=%q args=%#v", query, args)
	}
}

func TestParseSnapshot(t *testing.T) {
	xmin, xmax, xip, err := parseSnapshot("10:14:11,13")
	if err != nil || xmin != "10" || xmax != "14" || !reflect.DeepEqual(xip, []string{"11", "13"}) {
		t.Fatalf("parseSnapshot() = %q, %q, %#v, %v", xmin, xmax, xip, err)
	}
}
