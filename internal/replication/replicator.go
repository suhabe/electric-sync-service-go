package replication

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/electric-sql/electric-sync-go/internal/shape"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Replicator struct {
	databaseURL string
	publication string
	slot        string
	pool        *pgxpool.Pool
	manager     *shape.Manager
	logger      *slog.Logger
	active      atomic.Bool
	lastError   atomic.Value
}

func New(databaseURL, publication, slot string, pool *pgxpool.Pool, manager *shape.Manager, logger *slog.Logger) *Replicator {
	return &Replicator{databaseURL: databaseURL, publication: publication, slot: slot, pool: pool, manager: manager, logger: logger}
}

func (r *Replicator) Active() bool { return r.active.Load() }
func (r *Replicator) Error() error {
	value := r.lastError.Load()
	if value == nil {
		return nil
	}
	return errors.New(value.(string))
}

func (r *Replicator) Run(ctx context.Context) error {
	if err := r.prepare(ctx); err != nil {
		return err
	}
	backoff := time.Second
	for ctx.Err() == nil {
		err := r.stream(ctx)
		r.active.Store(false)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.lastError.Store(err.Error())
		r.logger.Error("logical replication disconnected", "error", err, "retry_in", backoff)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
	return ctx.Err()
}

func (r *Replicator) prepare(ctx context.Context) error {
	var exists bool
	if err := r.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname=$1)", r.publication).Scan(&exists); err != nil {
		return fmt.Errorf("check publication: %w", err)
	}
	if !exists {
		if _, err := r.pool.Exec(ctx, "CREATE PUBLICATION "+quoteIdentifier(r.publication)+" FOR ALL TABLES"); err != nil {
			return fmt.Errorf("create publication: %w", err)
		}
	}
	if err := r.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", r.slot).Scan(&exists); err != nil {
		return fmt.Errorf("check replication slot: %w", err)
	}
	if !exists {
		if _, err := r.pool.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'pgoutput')", r.slot); err != nil {
			return fmt.Errorf("create replication slot: %w", err)
		}
	}
	return nil
}

func (r *Replicator) stream(ctx context.Context) error {
	config, err := pgconn.ParseConfig(r.databaseURL)
	if err != nil {
		return err
	}
	config.RuntimeParams["replication"] = "database"
	config.RuntimeParams["application_name"] = "electric-sync-go-replication"
	connection, err := pgconn.ConnectConfig(ctx, config)
	if err != nil {
		return err
	}
	defer connection.Close(context.Background())
	startLSN, err := r.slotLSN(ctx)
	if err != nil {
		return err
	}
	command := fmt.Sprintf("START_REPLICATION SLOT %s LOGICAL %s (proto_version '1', publication_names '%s')", quoteIdentifier(r.slot), formatLSN(startLSN), strings.ReplaceAll(r.publication, "'", "''"))
	connection.Frontend().SendQuery(&pgproto3.Query{String: command})
	if err := connection.Frontend().Flush(); err != nil {
		return fmt.Errorf("start replication: %w", err)
	}
	for {
		message, err := connection.ReceiveMessage(ctx)
		if err != nil {
			return fmt.Errorf("start replication: %w", err)
		}
		switch message := message.(type) {
		case *pgproto3.CopyBothResponse:
			goto streaming
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("start replication: %s", message.Message)
		}
	}

streaming:
	r.active.Store(true)
	r.lastError.Store("")
	r.logger.Info("logical replication active", "slot", r.slot, "publication", r.publication, "lsn", formatLSN(startLSN))
	relations := make(map[uint32]Relation)
	transaction := pendingTransaction{}
	clientLSN := startLSN
	feedbackDeadline := time.Now().Add(10 * time.Second)
	for {
		receiveCtx := ctx
		cancel := func() {}
		if deadline, ok := ctx.Deadline(); !ok || feedbackDeadline.Before(deadline) {
			receiveCtx, cancel = context.WithDeadline(ctx, feedbackDeadline)
		}
		message, err := connection.ReceiveMessage(receiveCtx)
		cancel()
		if pgconn.Timeout(err) {
			if err := sendStatus(connection, clientLSN); err != nil {
				return err
			}
			feedbackDeadline = time.Now().Add(10 * time.Second)
			continue
		}
		if err != nil {
			return err
		}
		switch message := message.(type) {
		case *pgproto3.ErrorResponse:
			return errors.New(message.Message)
		case *pgproto3.CopyData:
			if len(message.Data) == 0 {
				continue
			}
			switch message.Data[0] {
			case 'k':
				if len(message.Data) >= 18 && message.Data[17] == 1 {
					if err := sendStatus(connection, clientLSN); err != nil {
						return err
					}
					feedbackDeadline = time.Now().Add(10 * time.Second)
				}
			case 'w':
				if len(message.Data) < 25 {
					return errors.New("truncated XLogData")
				}
				walStart := binary.BigEndian.Uint64(message.Data[1:9])
				decoded, err := Decode(message.Data[25:])
				if err != nil {
					return err
				}
				if err := r.consume(ctx, decoded, walStart, relations, &transaction); err != nil {
					return err
				}
				if commit, ok := decoded.(Commit); ok {
					clientLSN = commit.EndLSN
					if err := sendStatus(connection, clientLSN); err != nil {
						return err
					}
					feedbackDeadline = time.Now().Add(10 * time.Second)
				}
			}
		}
	}
}

type pendingTransaction struct {
	xid       uint32
	changes   []pendingChange
	truncates []Relation
}
type pendingChange struct {
	relation Relation
	kind     byte
	old      shape.Row
	new      shape.Row
}

func (r *Replicator) consume(ctx context.Context, message any, walStart uint64, relations map[uint32]Relation, transaction *pendingTransaction) error {
	switch message := message.(type) {
	case nil:
		return nil
	case Relation:
		relations[message.ID] = message
	case Begin:
		transaction.xid = message.XID
		transaction.changes = transaction.changes[:0]
		transaction.truncates = transaction.truncates[:0]
	case Insert:
		relation, ok := relations[message.RelationID]
		if !ok {
			return fmt.Errorf("unknown relation %d", message.RelationID)
		}
		transaction.changes = append(transaction.changes, pendingChange{relation: relation, kind: 'I', new: tupleRow(relation, message.New, nil)})
	case Update:
		relation, ok := relations[message.RelationID]
		if !ok {
			return fmt.Errorf("unknown relation %d", message.RelationID)
		}
		var old shape.Row
		if message.Old != nil {
			old = tupleRow(relation, *message.Old, nil)
		}
		newRow := tupleRow(relation, *message.New, old)
		if old == nil {
			old = identityRow(relation, newRow)
		}
		transaction.changes = append(transaction.changes, pendingChange{relation: relation, kind: 'U', old: old, new: newRow})
	case Delete:
		relation, ok := relations[message.RelationID]
		if !ok {
			return fmt.Errorf("unknown relation %d", message.RelationID)
		}
		transaction.changes = append(transaction.changes, pendingChange{relation: relation, kind: 'D', old: tupleRow(relation, message.Old, nil)})
	case Truncate:
		for _, relationID := range message.RelationIDs {
			relation, ok := relations[relationID]
			if !ok {
				return fmt.Errorf("unknown truncated relation %d", relationID)
			}
			transaction.truncates = append(transaction.truncates, relation)
		}
	case Commit:
		changes := make([]shape.Change, 0, len(transaction.changes))
		op := uint64(0)
		for _, change := range transaction.changes {
			changes = append(changes, shape.Change{
				Schema: change.relation.Namespace, Table: change.relation.Name, TXID: transaction.xid,
				LSN: message.EndLSN, Op: op, Old: change.old, New: change.new,
			})
			if change.kind == 'U' {
				op += 2
			} else {
				op++
			}
		}
		if err := r.manager.ApplyTransaction(ctx, changes); err != nil {
			r.logger.Error("apply replicated transaction", "error", err, "changes", len(changes))
		}
		for _, relation := range transaction.truncates {
			r.manager.InvalidateRelation(relation.Namespace, relation.Name)
			r.logger.Info("invalidated shapes after truncate", "relation", relation.Namespace+"."+relation.Name)
		}
		transaction.changes = transaction.changes[:0]
		transaction.truncates = transaction.truncates[:0]
	}
	_ = walStart
	return nil
}

func tupleRow(relation Relation, tuple Tuple, previous shape.Row) shape.Row {
	row := make(shape.Row, len(relation.Columns))
	for index, column := range relation.Columns {
		if index >= len(tuple.Values) {
			break
		}
		value := tuple.Values[index]
		switch value.Kind {
		case 'n':
			row[column.Name] = nil
		case 'u':
			if previousValue, ok := previous[column.Name]; ok {
				row[column.Name] = previousValue
			}
		case 't', 'b':
			copyValue := value.Data
			row[column.Name] = &copyValue
		}
	}
	return row
}

func identityRow(relation Relation, row shape.Row) shape.Row {
	identity := make(shape.Row)
	for _, column := range relation.Columns {
		if column.Flags&1 != 0 {
			identity[column.Name] = row[column.Name]
		}
	}
	if len(identity) == 0 {
		return row
	}
	return identity
}

func (r *Replicator) slotLSN(ctx context.Context) (uint64, error) {
	var value string
	if err := r.pool.QueryRow(ctx, "SELECT COALESCE(confirmed_flush_lsn, restart_lsn)::text FROM pg_replication_slots WHERE slot_name=$1", r.slot).Scan(&value); err != nil {
		return 0, err
	}
	return parseLSN(value)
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

func formatLSN(value uint64) string { return fmt.Sprintf("%X/%X", value>>32, uint32(value)) }

func sendStatus(connection *pgconn.PgConn, lsn uint64) error {
	data := make([]byte, 34)
	data[0] = 'r'
	binary.BigEndian.PutUint64(data[1:9], lsn)
	binary.BigEndian.PutUint64(data[9:17], lsn)
	binary.BigEndian.PutUint64(data[17:25], lsn)
	postgresEpochMicros := time.Now().UnixMicro() - 946684800*1_000_000
	binary.BigEndian.PutUint64(data[25:33], uint64(postgresEpochMicros))
	connection.Frontend().Send(&pgproto3.CopyData{Data: data})
	return connection.Frontend().Flush()
}

func quoteIdentifier(value string) string { return `"` + strings.ReplaceAll(value, `"`, `""`) + `"` }
