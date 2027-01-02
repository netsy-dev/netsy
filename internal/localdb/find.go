// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package localdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/netsy-dev/netsy/v2/internal/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (db *database) selectRecord(queryEnd string, latestPerKey bool, excludeDeleted bool, args ...any) (records []*proto.Record, err error) {
	query := "SELECT " +
		"revision, " +
		"key, " +
		"created, " +
		"deleted, " +
		"create_revision, " +
		"prev_revision, " +
		"version, " +
		"lease, " +
		"dek, " +
		"value, " +
		"created_at, " +
		"compacted_at, " +
		"leader_id, " +
		"replicated_at " +
		" FROM (SELECT " +
		"records.*," +
		"ROW_NUMBER() OVER (" +
		"PARTITION BY key ORDER BY revision DESC" +
		") as rn " +
		"FROM records " + queryEnd + ")"
	if latestPerKey || excludeDeleted {
		query += " WHERE"
	}
	if latestPerKey {
		query += " rn = 1"
	}
	if excludeDeleted {
		if latestPerKey {
			query += " AND"
		}
		query += " deleted = 0"
	}
	rows, err := db.conn.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var row proto.Record
		var createdAtStr string
		var compactedAtStr, replicatedAtStr sql.NullString
		err := rows.Scan(
			&row.Revision,
			&row.Key,
			&row.Created,
			&row.Deleted,
			&row.CreateRevision,
			&row.PrevRevision,
			&row.Version,
			&row.Lease,
			&row.Dek,
			&row.Value,
			&createdAtStr,
			&compactedAtStr,
			&row.LeaderId,
			&replicatedAtStr,
		)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}

		// Convert string timestamps to protobuf timestamps
		if createdAtStr != "" {
			if t, err := time.Parse(time.RFC3339Nano, createdAtStr); err == nil {
				row.CreatedAt = timestamppb.New(t)
			}
		}
		if compactedAtStr.Valid && compactedAtStr.String != "" {
			if t, err := time.Parse(time.RFC3339Nano, compactedAtStr.String); err == nil {
				row.CompactedAt = timestamppb.New(t)
			}
		}
		if replicatedAtStr.Valid && replicatedAtStr.String != "" {
			if t, err := time.Parse(time.RFC3339Nano, replicatedAtStr.String); err == nil {
				row.ReplicatedAt = timestamppb.New(t)
			}
		}

		records = append(records, &row)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return records, nil
}

func (db *database) FindRecordsBy(whereQuery string, whereArgs []any, revision int64, limit int64, order string) ([]*proto.Record, int64, error) {
	if order != "ASC" && order != "DESC" {
		return nil, 0, fmt.Errorf("invalid order: %s", order)
	}

	// Build WHERE clause
	whereClause := ""
	if whereQuery != "" {
		whereClause = fmt.Sprintf("WHERE (%s)", whereQuery)
	}
	if revision > 0 {
		if whereClause == "" {
			whereClause = "WHERE revision <= ?"
		} else {
			whereClause += " AND revision <= ?"
		}
		whereArgs = append(whereArgs, revision)
	}

	// Build ORDER BY clause
	orderClause := fmt.Sprintf("ORDER BY key %s, revision DESC", order)

	// Build LIMIT clause
	limitClause := ""
	if limit > 0 {
		limitClause = fmt.Sprintf("LIMIT %d", limit+1)
	}

	// Single query with CTE to get both count and records,
	// using UNION ALL to return first row for the total count, then
	// actual records after. The total count is required even when the
	// caller-supplied limit truncates the result set.
	query := fmt.Sprintf(`
		WITH filtered AS (
			SELECT
				revision, key, created, deleted, create_revision, prev_revision, version, lease, dek, value, created_at, compacted_at, leader_id, replicated_at,
				ROW_NUMBER() OVER (PARTITION BY key ORDER BY revision DESC) as rn
			FROM records
			%s
		)
		SELECT
			(SELECT COUNT(*) FROM filtered WHERE rn = 1 AND deleted = 0) as records_count,
			0 as revision, '' as key, 0 as created, 0 as deleted, 0 as create_revision, 0 as prev_revision, 0 as version, 0 as lease, 0 as dek, '' as value, '' as created_at, NULL as compacted_at, '' as leader_id, NULL as replicated_at
		UNION ALL
		SELECT
			0 as records_count,
			revision, key, created, deleted, create_revision, prev_revision, version, lease, dek, value, created_at, compacted_at, leader_id, replicated_at
		FROM filtered
		WHERE rn = 1 AND deleted = 0
		%s %s`, whereClause, orderClause, limitClause)
	rows, err := db.conn.Query(query, whereArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()

	// Parse query results - first row is always metadata, subsequent rows are records
	var records []*proto.Record
	var totalCount int64
	isFirstRow := true

	for rows.Next() {
		var totalCountValue int64
		var record proto.Record
		var createdAtStr string
		var compactedAtStr, replicatedAtStr sql.NullString

		err := rows.Scan(
			&totalCountValue, // records_count (only in first row)
			&record.Revision,
			&record.Key,
			&record.Created,
			&record.Deleted,
			&record.CreateRevision,
			&record.PrevRevision,
			&record.Version,
			&record.Lease,
			&record.Dek,
			&record.Value,
			&createdAtStr,
			&compactedAtStr,
			&record.LeaderId,
			&replicatedAtStr,
		)
		if err != nil {
			return nil, 0, err
		}

		// First row contains metadata
		if isFirstRow {
			totalCount = totalCountValue
			isFirstRow = false
			continue // Skip to next row for actual records
		}

		// Convert string timestamps to protobuf timestamps
		if createdAtStr != "" {
			if t, err := time.Parse(time.RFC3339Nano, createdAtStr); err == nil {
				record.CreatedAt = timestamppb.New(t)
			}
		}
		if compactedAtStr.Valid && compactedAtStr.String != "" {
			if t, err := time.Parse(time.RFC3339Nano, compactedAtStr.String); err == nil {
				record.CompactedAt = timestamppb.New(t)
			}
		}
		if replicatedAtStr.Valid && replicatedAtStr.String != "" {
			if t, err := time.Parse(time.RFC3339Nano, replicatedAtStr.String); err == nil {
				record.ReplicatedAt = timestamppb.New(t)
			}
		}

		records = append(records, &record)
	}
	if err = rows.Err(); err != nil {
		return nil, 0, err
	}

	return records, totalCount, nil
}

func (db *database) FindRecordsForRangeStream(whereQuery string, whereArgs []any, revision int64, limit int64, order string, afterKey []byte) ([]*proto.Record, error) {
	if order != "ASC" && order != "DESC" {
		return nil, fmt.Errorf("invalid order: %s", order)
	}
	// Build WHERE clause
	whereClause := ""
	if whereQuery != "" {
		whereClause = fmt.Sprintf("WHERE (%s)", whereQuery)
	}
	if revision > 0 {
		if whereClause == "" {
			whereClause = "WHERE revision <= ?"
		} else {
			whereClause += " AND revision <= ?"
		}
		whereArgs = append(whereArgs, revision)
	}

	// Build cursor clause
	cursorClause := ""
	if len(afterKey) > 0 {
		cursorOperator := ">"
		if order == "DESC" {
			cursorOperator = "<"
		}
		cursorClause = fmt.Sprintf("AND key %s ?", cursorOperator)
		whereArgs = append(whereArgs, afterKey)
	}

	// Build ORDER BY clause
	orderClause := fmt.Sprintf("ORDER BY key %s, revision DESC", order)

	// Build LIMIT clause
	limitClause := ""
	if limit > 0 {
		limitClause = "LIMIT ?"
		whereArgs = append(whereArgs, limit)
	}

	query := fmt.Sprintf(`
		WITH filtered AS (
			SELECT
				revision, key, created, deleted, create_revision, prev_revision, version, lease, dek, value, created_at, compacted_at, leader_id, replicated_at,
				ROW_NUMBER() OVER (PARTITION BY key ORDER BY revision DESC) as rn
			FROM records
			%s
		)
		SELECT
			revision, key, created, deleted, create_revision, prev_revision, version, lease, dek, value, created_at, compacted_at, leader_id, replicated_at
		FROM filtered
		WHERE rn = 1 AND deleted = 0
		%s
		%s %s`,
		whereClause,
		cursorClause,
		orderClause,
		limitClause,
	)

	rows, err := db.conn.Query(query, whereArgs...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var records []*proto.Record

	for rows.Next() {
		var record proto.Record
		var createdAtStr string
		var compactedAtStr, replicatedAtStr sql.NullString

		err := rows.Scan(
			&record.Revision,
			&record.Key,
			&record.Created,
			&record.Deleted,
			&record.CreateRevision,
			&record.PrevRevision,
			&record.Version,
			&record.Lease,
			&record.Dek,
			&record.Value,
			&createdAtStr,
			&compactedAtStr,
			&record.LeaderId,
			&replicatedAtStr,
		)
		if err != nil {
			return nil, err
		}

		// Convert string timestamps to protobuf timestamps
		if createdAtStr != "" {
			if t, err := time.Parse(time.RFC3339Nano, createdAtStr); err == nil {
				record.CreatedAt = timestamppb.New(t)
			}
		}
		if compactedAtStr.Valid && compactedAtStr.String != "" {
			if t, err := time.Parse(time.RFC3339Nano, compactedAtStr.String); err == nil {
				record.CompactedAt = timestamppb.New(t)
			}
		}
		if replicatedAtStr.Valid && replicatedAtStr.String != "" {
			if t, err := time.Parse(time.RFC3339Nano, replicatedAtStr.String); err == nil {
				record.ReplicatedAt = timestamppb.New(t)
			}
		}

		records = append(records, &record)
	}

	if err = rows.Err(); err != nil {
		return nil, err
	}

	return records, nil
}

// FindAllRecordsForSnapshot returns all records up to the specified revision,
// including deleted records (needed for proper snapshot creation)
func (db *database) FindAllRecordsForSnapshot(upToRevision int64) ([]*proto.Record, error) {
	queryEnd := "WHERE revision <= ? ORDER BY revision ASC"
	var records []*proto.Record
	var err error
	// latestPerKey=false, excludeDeleted=false - we want all non-compacted records including deleted ones
	records, err = db.selectRecord(queryEnd, false, false, upToRevision)
	if err != nil {
		return nil, err
	}
	return records, nil
}

// FindRecordsAfterRevision returns every record with a revision greater than
// the provided revision, ordered ascending by revision.
func (db *database) FindRecordsAfterRevision(revision int64) ([]*proto.Record, error) {
	queryEnd := "WHERE revision > ? ORDER BY revision ASC"

	records, err := db.selectRecord(queryEnd, false, false, revision)
	if err != nil {
		return nil, err
	}

	return records, nil
}

const selectRecordColumns = "SELECT " +
	"revision, " +
	"key, " +
	"created, " +
	"deleted, " +
	"create_revision, " +
	"prev_revision, " +
	"version, " +
	"lease, " +
	"dek, " +
	"value, " +
	"created_at, " +
	"compacted_at, " +
	"leader_id, " +
	"replicated_at " +
	"FROM records "

// CatchUpRows keeps a consistent view of committed Records during Replica catch-up.
type CatchUpRows struct {
	rows  *sql.Rows
	ready bool
}

// FindRecordsByRevisionRange pins a snapshot of the requested revisions in ascending order.
func (db *database) FindRecordsByRevisionRange(ctx context.Context, startExclusive, endInclusive int64) (*CatchUpRows, error) {
	rows, err := db.conn.QueryContext(ctx, selectRecordColumns+"WHERE revision > ? AND revision <= ? ORDER BY revision", startExclusive, endInclusive)
	if err != nil {
		return nil, err
	}
	// SQLite establishes the snapshot on the first step, not on prepare.
	ready := rows.Next()
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	return &CatchUpRows{rows: rows, ready: ready}, nil
}

// Next returns the next record in revision order, or sql.ErrNoRows at the end.
func (r *CatchUpRows) Next() (*proto.Record, error) {
	if !r.ready {
		if err := r.rows.Err(); err != nil {
			return nil, err
		}
		return nil, sql.ErrNoRows
	}
	record, err := scanRecord(r.rows)
	r.ready = r.rows.Next()
	return record, err
}

// Close releases the SQLite snapshot.
func (r *CatchUpRows) Close() error { return r.rows.Close() }

// FindRecordByRev returns the record at rev, or sql.ErrNoRows if it is missing.
func (db *database) FindRecordByRev(rev int64) (record *proto.Record, err error) {
	return scanRecord(db.conn.QueryRow(selectRecordColumns+"WHERE revision = ?", rev))
}

// scanRecord decodes a SQLite row into a replication record.
func scanRecord(rows interface{ Scan(...any) error }) (*proto.Record, error) {
	var row proto.Record
	var createdAtStr string
	var compactedAtStr, replicatedAtStr sql.NullString
	err := rows.Scan(
		&row.Revision,
		&row.Key,
		&row.Created,
		&row.Deleted,
		&row.CreateRevision,
		&row.PrevRevision,
		&row.Version,
		&row.Lease,
		&row.Dek,
		&row.Value,
		&createdAtStr,
		&compactedAtStr,
		&row.LeaderId,
		&replicatedAtStr,
	)
	if err != nil {
		return nil, err
	}
	// Convert string timestamps to protobuf timestamps
	if createdAtStr != "" {
		if t, err := time.Parse(time.RFC3339Nano, createdAtStr); err == nil {
			row.CreatedAt = timestamppb.New(t)
		}
	}
	if compactedAtStr.Valid && compactedAtStr.String != "" {
		if t, err := time.Parse(time.RFC3339Nano, compactedAtStr.String); err == nil {
			row.CompactedAt = timestamppb.New(t)
		}
	}
	if replicatedAtStr.Valid && replicatedAtStr.String != "" {
		if t, err := time.Parse(time.RFC3339Nano, replicatedAtStr.String); err == nil {
			row.ReplicatedAt = timestamppb.New(t)
		}
	}
	return &row, nil
}
