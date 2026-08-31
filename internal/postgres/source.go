package postgres

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/electric-sql/electric-sync-go/internal/shape"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

type Source struct {
	Pool *pgxpool.Pool
}

func Open(ctx context.Context, databaseURL string) (*Source, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse pooled database URL: %w", err)
	}
	config.ConnConfig.RuntimeParams["application_name"] = "electric-sync-go-query"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create query pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	return &Source{Pool: pool}, nil
}

func (s *Source) Close() { s.Pool.Close() }

func (s *Source) Snapshot(ctx context.Context, definition shape.Definition) (shape.Snapshot, error) {
	table, err := s.inspect(ctx, definition.Schema, definition.Table)
	if err != nil {
		return shape.Snapshot{}, err
	}
	columns, err := selectedColumns(definition, table)
	if err != nil {
		return shape.Snapshot{}, err
	}
	query, args, err := selectSQL(definition, columns, nil, table)
	if err != nil {
		return shape.Snapshot{}, err
	}
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return shape.Snapshot{}, err
	}
	defer tx.Rollback(ctx)
	var lsnText, ignoredSnapshot string
	if err := tx.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text, txid_current_snapshot()::text").Scan(&lsnText, &ignoredSnapshot); err != nil {
		return shape.Snapshot{}, err
	}
	startLSN, err := parseLSN(lsnText)
	if err != nil {
		return shape.Snapshot{}, err
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return shape.Snapshot{}, &ValidationError{Field: "where", Message: err.Error()}
	}
	defer rows.Close()
	result, err := collectRows(rows, columns)
	if err != nil {
		return shape.Snapshot{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return shape.Snapshot{}, err
	}
	return shape.Snapshot{Rows: result, Table: table, StartLSN: startLSN}, nil
}

func (s *Source) QuerySubset(ctx context.Context, definition shape.Definition, subset shape.Subset) (shape.SubsetSnapshot, error) {
	table, err := s.inspect(ctx, definition.Schema, definition.Table)
	if err != nil {
		return shape.SubsetSnapshot{}, err
	}
	columns, err := selectedColumns(definition, table)
	if err != nil {
		return shape.SubsetSnapshot{}, err
	}
	query, args, err := subsetSQL(definition, subset, columns, table)
	if err != nil {
		return shape.SubsetSnapshot{}, err
	}
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return shape.SubsetSnapshot{}, err
	}
	defer tx.Rollback(ctx)
	var snapshotText, lsnText string
	if err := tx.QueryRow(ctx, "SELECT pg_current_snapshot()::text, pg_current_wal_lsn()::text").Scan(&snapshotText, &lsnText); err != nil {
		return shape.SubsetSnapshot{}, err
	}
	xmin, xmax, xip, err := parseSnapshot(snapshotText)
	if err != nil {
		return shape.SubsetSnapshot{}, err
	}
	lsn, err := parseLSN(lsnText)
	if err != nil {
		return shape.SubsetSnapshot{}, err
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		field := "subset.where"
		if subset.Where == "" && subset.OrderBy != "" {
			field = "subset.order_by"
		}
		return shape.SubsetSnapshot{}, &ValidationError{Field: field, Message: err.Error()}
	}
	defer rows.Close()
	result, err := collectRows(rows, columns)
	if err != nil {
		return shape.SubsetSnapshot{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return shape.SubsetSnapshot{}, err
	}
	var random [4]byte
	if _, err := rand.Read(random[:]); err != nil {
		return shape.SubsetSnapshot{}, err
	}
	mark := int32(binary.BigEndian.Uint32(random[:]) & 0x7fffffff)
	return shape.SubsetSnapshot{
		Metadata: shape.SnapshotMetadata{
			XMin: xmin, XMax: xmax, XIPList: xip, SnapshotMark: mark,
			DatabaseLSN: strconv.FormatUint(lsn, 10),
		},
		Rows: result, Table: table,
	}, nil
}

func (s *Source) Lookup(ctx context.Context, definition shape.Definition, table shape.TableInfo, identity shape.Row) (shape.Row, bool, error) {
	columns, err := selectedColumns(definition, table)
	if err != nil {
		return nil, false, err
	}
	query, args, err := selectSQL(definition, columns, identity, table)
	if err != nil {
		return nil, false, err
	}
	rows, err := s.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	result, err := collectRows(rows, columns)
	if err != nil {
		return nil, false, err
	}
	if len(result) == 0 {
		return nil, false, nil
	}
	return result[0], true, nil
}

func (s *Source) inspect(ctx context.Context, schemaName, tableName string) (shape.TableInfo, error) {
	const query = `
SELECT a.attname, t.typname, a.attnotnull, a.atttypmod,
       array_position(i.indkey, a.attnum) AS pk_position
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
LEFT JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary
WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')
ORDER BY a.attnum`
	rows, err := s.Pool.Query(ctx, query, schemaName, tableName)
	if err != nil {
		return shape.TableInfo{}, err
	}
	defer rows.Close()
	info := shape.TableInfo{}
	for rows.Next() {
		var column shape.Column
		var pkPosition *int
		if err := rows.Scan(&column.Name, &column.Type, &column.NotNull, &column.TypeMod, &pkPosition); err != nil {
			return shape.TableInfo{}, err
		}
		column.PKPosition = pkPosition
		info.Columns = append(info.Columns, column)
	}
	if err := rows.Err(); err != nil {
		return shape.TableInfo{}, err
	}
	if len(info.Columns) == 0 {
		return shape.TableInfo{}, &ValidationError{
			Field:   "table",
			Message: fmt.Sprintf(`Table %q.%q does not exist. If the table name contains capitals or special characters you must quote it.`, schemaName, tableName),
		}
	}
	positions := make(map[int]string)
	for _, column := range info.Columns {
		if column.PKPosition != nil {
			positions[*column.PKPosition] = column.Name
		}
	}
	for index := 0; index < len(positions); index++ {
		info.PrimaryKey = append(info.PrimaryKey, positions[index])
	}
	return info, nil
}

func selectedColumns(definition shape.Definition, table shape.TableInfo) ([]string, error) {
	if len(definition.Columns) == 0 && len(definition.QueryableColumns) == 0 {
		columns := make([]string, 0, len(table.Columns))
		for _, column := range table.Columns {
			columns = append(columns, column.Name)
		}
		return columns, nil
	}
	available := make(map[string]bool, len(table.Columns))
	for _, column := range table.Columns {
		available[column.Name] = true
	}
	queryable := definition.QueryableColumns
	if len(queryable) == 0 {
		queryable = make([]string, 0, len(table.Columns))
		for _, column := range table.Columns {
			queryable = append(queryable, column.Name)
		}
	}
	queryableSet := make(map[string]bool, len(queryable))
	for _, name := range queryable {
		if !available[name] {
			return nil, &ValidationError{Field: "queryable_columns", Message: fmt.Sprintf("Unknown column %q", name)}
		}
		queryableSet[name] = true
	}
	for _, name := range table.PrimaryKey {
		if !queryableSet[name] {
			return nil, &ValidationError{Field: "queryable_columns", Message: "The list of queryable columns must include all primary key columns, missing: " + name}
		}
	}
	selected := definition.Columns
	if len(selected) == 0 {
		selected = queryable
	}
	selectedSet := make(map[string]bool, len(selected))
	for _, name := range selected {
		if !available[name] {
			return nil, &ValidationError{Field: "columns", Message: fmt.Sprintf("Unknown column %q", name)}
		}
		if !queryableSet[name] {
			return nil, &ValidationError{Field: "columns", Message: fmt.Sprintf("Selected column %q is not queryable", name)}
		}
		selectedSet[name] = true
	}
	for _, name := range table.PrimaryKey {
		if !selectedSet[name] {
			return nil, &ValidationError{Field: "columns", Message: "The list of columns must include all primary key columns, missing: " + name}
		}
	}
	return append([]string(nil), selected...), nil
}

func subsetSQL(definition shape.Definition, subset shape.Subset, columns []string, table shape.TableInfo) (string, []any, error) {
	if (subset.Limit != nil || subset.Offset != nil) && subset.OrderBy == "" {
		return "", nil, &ValidationError{Field: "subset.order_by", Message: "is required when limit or offset is set"}
	}
	if subset.Where != "" && containsSQLToken(subset.Where, "select") {
		return "", nil, &ValidationError{Field: "subset.where", Message: "Subqueries are not allowed in subsets"}
	}
	baseArgs, err := parameterArgs(definition.Params)
	if err != nil {
		return "", nil, &ValidationError{Field: "params", Message: err.Error()}
	}
	subsetArgs, err := parameterArgs(subset.Params)
	if err != nil {
		return "", nil, &ValidationError{Field: "subset.params", Message: err.Error()}
	}
	queryable := definition.QueryableColumns
	if len(queryable) == 0 {
		queryable = make([]string, 0, len(table.Columns))
		for _, column := range table.Columns {
			queryable = append(queryable, column.Name)
		}
	}
	innerColumns := make([]string, len(queryable))
	for index, column := range queryable {
		innerColumns[index] = quoteIdentifier(column)
	}
	selects := make([]string, len(columns))
	for index, column := range columns {
		selects[index] = quoteIdentifier(column) + "::text"
	}
	inner := "SELECT " + strings.Join(innerColumns, ", ") + " FROM " + quoteIdentifier(definition.Schema) + "." + quoteIdentifier(definition.Table)
	if definition.Where != "" {
		inner += " WHERE (" + definition.Where + ")"
	}
	typedQuery := "SELECT " + strings.Join(innerColumns, ", ") + " FROM (" + inner + ") AS electric_subset"
	if subset.Where != "" {
		typedQuery += " WHERE (" + shiftPlaceholders(subset.Where, len(baseArgs)) + ")"
	}
	if subset.OrderBy != "" {
		typedQuery += " ORDER BY " + subset.OrderBy
	}
	if subset.Limit != nil {
		typedQuery += " LIMIT " + strconv.Itoa(*subset.Limit)
	}
	if subset.Offset != nil {
		typedQuery += " OFFSET " + strconv.Itoa(*subset.Offset)
	}
	query := "SELECT " + strings.Join(selects, ", ") + " FROM (" + typedQuery + ") AS electric_subset_result"
	return query, append(baseArgs, subsetArgs...), nil
}

func parseSnapshot(value string) (string, string, []string, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 3 {
		return "", "", nil, fmt.Errorf("invalid PostgreSQL snapshot %q", value)
	}
	xip := []string{}
	if parts[2] != "" {
		xip = strings.Split(parts[2], ",")
	}
	return parts[0], parts[1], xip, nil
}

// shiftPlaceholders adjusts positional parameters in SQL while ignoring
// quoted text, quoted identifiers, and SQL comments.
func shiftPlaceholders(sql string, delta int) string {
	if delta == 0 {
		return sql
	}
	var out strings.Builder
	for i := 0; i < len(sql); {
		switch {
		case sql[i] == '$' && dollarQuoteDelimiter(sql[i:]) != "":
			delimiter := dollarQuoteDelimiter(sql[i:])
			end := strings.Index(sql[i+len(delimiter):], delimiter)
			if end < 0 {
				out.WriteString(sql[i:])
				return out.String()
			}
			end += i + len(delimiter)*2
			out.WriteString(sql[i:end])
			i = end
		case sql[i] == '\'' || sql[i] == '"':
			quote := sql[i]
			start := i
			i++
			for i < len(sql) {
				if sql[i] == quote {
					if i+1 < len(sql) && sql[i+1] == quote {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			out.WriteString(sql[start:i])
		case i+1 < len(sql) && sql[i:i+2] == "--":
			end := strings.IndexByte(sql[i:], '\n')
			if end < 0 {
				out.WriteString(sql[i:])
				return out.String()
			}
			out.WriteString(sql[i : i+end+1])
			i += end + 1
		case i+1 < len(sql) && sql[i:i+2] == "/*":
			end := strings.Index(sql[i+2:], "*/")
			if end < 0 {
				out.WriteString(sql[i:])
				return out.String()
			}
			end += i + 4
			out.WriteString(sql[i:end])
			i = end
		case sql[i] == '$' && i+1 < len(sql) && sql[i+1] >= '0' && sql[i+1] <= '9':
			j := i + 1
			for j < len(sql) && sql[j] >= '0' && sql[j] <= '9' {
				j++
			}
			n, _ := strconv.Atoi(sql[i+1 : j])
			out.WriteByte('$')
			out.WriteString(strconv.Itoa(n + delta))
			i = j
		default:
			out.WriteByte(sql[i])
			i++
		}
	}
	return out.String()
}

func containsSQLToken(sql, wanted string) bool {
	wanted = strings.ToLower(wanted)
	for i := 0; i < len(sql); {
		if delimiter := dollarQuoteDelimiter(sql[i:]); delimiter != "" {
			end := strings.Index(sql[i+len(delimiter):], delimiter)
			if end < 0 {
				return false
			}
			i += len(delimiter)*2 + end
			continue
		}
		if sql[i] == '\'' || sql[i] == '"' {
			quote := sql[i]
			i++
			for i < len(sql) {
				if sql[i] == quote {
					if i+1 < len(sql) && sql[i+1] == quote {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			continue
		}
		if i+1 < len(sql) && sql[i:i+2] == "--" {
			if end := strings.IndexByte(sql[i:], '\n'); end >= 0 {
				i += end + 1
				continue
			}
			return false
		}
		if i+1 < len(sql) && sql[i:i+2] == "/*" {
			if end := strings.Index(sql[i+2:], "*/"); end >= 0 {
				i += end + 4
				continue
			}
			return false
		}
		if isSQLIdentByte(sql[i]) {
			start := i
			for i < len(sql) && isSQLIdentByte(sql[i]) {
				i++
			}
			if strings.EqualFold(sql[start:i], wanted) {
				return true
			}
			continue
		}
		i++
	}
	return false
}

func dollarQuoteDelimiter(sql string) string {
	if len(sql) < 2 || sql[0] != '$' {
		return ""
	}
	for i := 1; i < len(sql); i++ {
		if sql[i] == '$' {
			return sql[:i+1]
		}
		if !(sql[i] == '_' || sql[i] >= 'a' && sql[i] <= 'z' || sql[i] >= 'A' && sql[i] <= 'Z' || i > 1 && sql[i] >= '0' && sql[i] <= '9') {
			return ""
		}
	}
	return ""
}

func isSQLIdentByte(value byte) bool {
	return value == '_' || value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9'
}

func selectSQL(definition shape.Definition, columns []string, identity shape.Row, table shape.TableInfo) (string, []any, error) {
	args, err := parameterArgs(definition.Params)
	if err != nil {
		return "", nil, &ValidationError{Field: "params", Message: err.Error()}
	}
	selects := make([]string, len(columns))
	for index, column := range columns {
		selects[index] = quoteIdentifier(column) + "::text"
	}
	conditions := make([]string, 0, 2)
	if definition.Where != "" {
		conditions = append(conditions, "("+definition.Where+")")
	}
	if identity != nil {
		keyColumns := table.PrimaryKey
		if len(keyColumns) == 0 {
			keyColumns = make([]string, 0, len(identity))
			for name := range identity {
				keyColumns = append(keyColumns, name)
			}
			sort.Strings(keyColumns)
		}
		for _, name := range keyColumns {
			value, ok := identity[name]
			if !ok {
				return "", nil, fmt.Errorf("replication identity is missing column %q", name)
			}
			if value == nil {
				conditions = append(conditions, quoteIdentifier(name)+" IS NULL")
				continue
			}
			args = append(args, *value)
			conditions = append(conditions, fmt.Sprintf("%s::text = $%d", quoteIdentifier(name), len(args)))
		}
	}
	query := "SELECT " + strings.Join(selects, ", ") + " FROM " + quoteIdentifier(definition.Schema) + "." + quoteIdentifier(definition.Table)
	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}
	if identity != nil {
		query += " LIMIT 1"
	}
	return query, args, nil
}

func parameterArgs(params map[string]string) ([]any, error) {
	max := 0
	for key := range params {
		position, err := strconv.Atoi(key)
		if err != nil || position < 1 {
			return nil, fmt.Errorf("parameter keys must be positive integers")
		}
		if position > max {
			max = position
		}
	}
	args := make([]any, max)
	for index := 1; index <= max; index++ {
		value, ok := params[strconv.Itoa(index)]
		if !ok {
			return nil, fmt.Errorf("parameter $%d is missing", index)
		}
		args[index-1] = value
	}
	return args, nil
}

func collectRows(rows pgx.Rows, columns []string) ([]shape.Row, error) {
	result := make([]shape.Row, 0)
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, err
		}
		row := make(shape.Row, len(columns))
		for index, column := range columns {
			if values[index] == nil {
				row[column] = nil
				continue
			}
			value, ok := values[index].(string)
			if !ok {
				value = fmt.Sprint(values[index])
			}
			row[column] = &value
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

func quoteIdentifier(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}

func parseLSN(value string) (uint64, error) {
	parts := strings.Split(value, "/")
	if len(parts) != 2 {
		return 0, fmt.Errorf("invalid LSN %q", value)
	}
	high, err := strconv.ParseUint(parts[0], 16, 32)
	if err != nil {
		return 0, err
	}
	low, err := strconv.ParseUint(parts[1], 16, 32)
	if err != nil {
		return 0, err
	}
	return high<<32 | low, nil
}

func IsValidationError(err error) (*ValidationError, bool) {
	var target *ValidationError
	ok := errors.As(err, &target)
	return target, ok
}
