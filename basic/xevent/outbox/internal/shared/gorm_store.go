// Copyright 2022 The codesjoy Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shared

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/codesjoy/pkg/basic/xevent/outbox/debezium"
	outbox "github.com/codesjoy/pkg/basic/xevent/outbox/relay"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ErrUnsupportedDialect indicates the configured SQL dialect is not supported.
var ErrUnsupportedDialect = errors.New("xevent outbox shared gorm dialect is unsupported")

const (
	minClaimScanBatchSize = 64
	maxClaimScanBatchSize = 1024
	maxBlockedFilterKeys  = 512
	claimCandidateBuffer  = 32
)

// Dialect selects the SQL strategy used by GORMStore.
type Dialect string

const (
	// DialectStandard uses portable SQL without dialect-specific locking.
	DialectStandard Dialect = "standard"
	// DialectMySQL uses MySQL-specific primary-key FOR UPDATE SKIP LOCKED.
	DialectMySQL Dialect = "mysql"
	// DialectPostgres uses PostgreSQL-specific primary-key SKIP LOCKED with RETURNING.
	DialectPostgres Dialect = "postgres"
)

// GORMStoreConfig configures the shared GORM-backed store implementation.
type GORMStoreConfig struct {
	// DB is the GORM database handle used for all operations.
	DB *gorm.DB
	// TableName overrides the default outbox table name when non-empty.
	TableName string
	// Dialect selects the SQL strategy; auto-detected when empty.
	Dialect Dialect
	// SessionFromContext optionally extracts a per-request GORM session from ctx.
	SessionFromContext func(context.Context) *gorm.DB
	// DisablePartitionOrder skips per-partition head-of-line blocking during
	// Claim so all due records can be claimed concurrently regardless of
	// PartitionKey. Leave false (default) to preserve strict per-partition ordering.
	DisablePartitionOrder bool
}

type compiledSQL struct {
	scanFirstPageSQL      string
	scanNextPageSQL       string
	scanNextPageSkipSQL   string
	claimPostgresByIDsSQL string
	lockMySQLByIDsSQL     string
	updateMySQLLockedSQL  string
	updateStandardSQL     string
	selectStandardSQL     string

	markSentSQL        string
	markSentBatchSQL   string
	deleteSentBatchSQL string
	retrySQL           string
	failSQL            string
	countRelayByIDSQL  string
	countRelayByIDsSQL string

	deleteCDCBeforeMySQL      string
	deleteCDCBeforeSubquery   string
	deleteRelayBeforeMySQL    string
	deleteRelayBeforeSubquery string
}

// GORMStore persists shared outbox rows through GORM.
type GORMStore struct {
	db                    *gorm.DB
	tableName             string
	dialect               Dialect
	sessionFromContext    func(context.Context) *gorm.DB
	disablePartitionOrder bool

	sqlOnce sync.Once
	sql     compiledSQL
}

// CutoverRequest controls one relay backlog cutover run.
type CutoverRequest struct {
	// Now is the reference time for eligibility checks.
	Now time.Time
	// BatchSize limits how many records are migrated in one transaction.
	BatchSize int
}

type claimScanRow struct {
	ID           uint64     `gorm:"column:id"`
	PartitionKey string     `gorm:"column:partition_key"`
	Status       string     `gorm:"column:status"`
	AvailableAt  time.Time  `gorm:"column:available_at"`
	ClaimUntil   *time.Time `gorm:"column:claim_until"`
}

// NewGORMStore creates a configured shared GORM-backed outbox store.
func NewGORMStore(cfg GORMStoreConfig) (*GORMStore, error) {
	if cfg.DB == nil {
		return nil, errors.New("xevent outbox shared gorm db is nil")
	}

	tableName := strings.TrimSpace(cfg.TableName)
	if tableName == "" {
		tableName = DefaultTableName
	}

	dialect, err := ResolveDialect(cfg.DB, cfg.Dialect)
	if err != nil {
		return nil, err
	}

	return &GORMStore{
		db:                    cfg.DB,
		tableName:             tableName,
		dialect:               dialect,
		sessionFromContext:    cfg.SessionFromContext,
		disablePartitionOrder: cfg.DisablePartitionOrder,
	}, nil
}

// AppendRelay inserts one relay outbox row and updates record with the
// database-assigned values.
func (s *GORMStore) AppendRelay(ctx context.Context, record *outbox.Record) error {
	if record == nil {
		return errors.New("xevent outbox record is nil")
	}
	ctx = NormalizeContext(ctx)

	stored := RelayRecordToDBRecord(*record, time.Now().UTC())
	if err := s.session(ctx).Table(s.tableName).Create(&stored).Error; err != nil {
		return err
	}
	*record = ownedDBRecordToRelayRecord(stored)
	return nil
}

// AppendRelayBatch inserts multiple relay outbox rows in a single multi-row
// INSERT statement and updates each input record in place.
func (s *GORMStore) AppendRelayBatch(ctx context.Context, records []*outbox.Record) error {
	if len(records) == 0 {
		return nil
	}
	for _, record := range records {
		if record == nil {
			return errors.New("xevent outbox record is nil")
		}
	}
	ctx = NormalizeContext(ctx)

	now := time.Now().UTC()
	stored := make([]DBRecord, len(records))
	for i, record := range records {
		stored[i] = RelayRecordToDBRecord(*record, now)
	}
	if err := s.session(ctx).Table(s.tableName).Create(&stored).Error; err != nil {
		return err
	}
	for i, record := range records {
		if i < len(stored) {
			*record = ownedDBRecordToRelayRecord(stored[i])
		}
	}
	return nil
}

// ClaimRelay reserves one batch of eligible relay records ordered by
// available_at then id. Partition-level head-of-line filtering runs in Go over
// a lightweight lock-free metadata scan so database queries stay flat and
// primary-key driven, avoiding idle transactions and analytical SQL.
func (s *GORMStore) ClaimRelay(
	ctx context.Context,
	req outbox.ClaimRequest,
) ([]outbox.Record, error) {
	ctx = NormalizeContext(ctx)

	req, err := normalizeRelayClaimRequest(req)
	if err != nil {
		return nil, err
	}

	session := s.session(ctx)
	claimUntil := req.Now.Add(req.ClaimTTL).UTC()

	var claimed []DBRecord
	switch s.dialect {
	case DialectPostgres:
		// Single atomic UPDATE ... RETURNING without explicit BEGIN/COMMIT wrapper.
		claimed, err = s.claimRelayPostgres(session, req, claimUntil)
	case DialectMySQL:
		ids, scanErr := s.selectCandidateIDs(session, req)
		if scanErr != nil || len(ids) == 0 {
			return nil, scanErr
		}
		err = session.Transaction(func(tx *gorm.DB) error {
			var claimErr error
			claimed, claimErr = s.claimByIDsMySQL(tx, ids, req, claimUntil)
			return claimErr
		})
	default:
		ids, scanErr := s.selectCandidateIDs(session, req)
		if scanErr != nil || len(ids) == 0 {
			return nil, scanErr
		}
		err = session.Transaction(func(tx *gorm.DB) error {
			var claimErr error
			claimed, claimErr = s.claimSelectedRelayRecords(tx, ids, req, claimUntil)
			return claimErr
		})
	}
	if err != nil || len(claimed) == 0 {
		return nil, err
	}

	records := make([]outbox.Record, len(claimed))
	for i := range claimed {
		records[i] = ownedDBRecordToRelayRecord(claimed[i])
	}
	return records, nil
}

// ClaimRelayMySQLForTest exposes the MySQL-specific relay claim path to package-local tests.
func (s *GORMStore) ClaimRelayMySQLForTest(
	tx *gorm.DB,
	req outbox.ClaimRequest,
	claimUntil time.Time,
) ([]DBRecord, error) {
	return s.claimRelayMySQL(tx, req, claimUntil)
}

// ClaimRelayPostgresForTest exposes the PostgreSQL-specific relay claim path to package-local tests.
func (s *GORMStore) ClaimRelayPostgresForTest(
	tx *gorm.DB,
	req outbox.ClaimRequest,
	claimUntil time.Time,
) ([]DBRecord, error) {
	return s.claimRelayPostgres(tx, req, claimUntil)
}

// SelectClaimCandidatesForTest exposes the raw candidate query helper to package-local tests.
func (s *GORMStore) SelectClaimCandidatesForTest(
	tx *gorm.DB,
	sqlText string,
	args ...any,
) ([]DBRecord, error) {
	return s.selectClaimCandidates(tx, sqlText, args...)
}

// ClaimSelectedRelayRecordsForTest exposes the optimistic claim update helper to package-local tests.
func (s *GORMStore) ClaimSelectedRelayRecordsForTest(
	tx *gorm.DB,
	ids []uint64,
	req outbox.ClaimRequest,
	claimUntil time.Time,
) ([]DBRecord, error) {
	return s.claimSelectedRelayRecords(tx, ids, req, claimUntil)
}

// MarkRelaySent marks one claimed relay record as sent.
func (s *GORMStore) MarkRelaySent(ctx context.Context, req outbox.MarkSentRequest) error {
	ctx = NormalizeContext(ctx)

	req, err := normalizeRelayMarkSentRequest(req)
	if err != nil {
		return err
	}

	session := s.session(ctx)
	stmts := s.statements(session)
	return s.execSingleClaimedTransition(
		session,
		req.ID,
		stmts.markSentSQL,
		req.SentAt,
		req.Now,
		req.ID,
		req.Owner,
	)
}

// MarkRelaySentBatch marks multiple claimed relay records as sent in a single
// primary-key SQL statement.
func (s *GORMStore) MarkRelaySentBatch(
	ctx context.Context,
	ids []uint64,
	req outbox.MarkSentRequest,
) error {
	ctx = NormalizeContext(ctx)

	req, err := normalizeRelayMarkSentRequest(req)
	if err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}
	if len(ids) == 1 {
		req.ID = ids[0]
		return s.MarkRelaySent(ctx, req)
	}

	uniqueIDs := deduplicateIDs(ids)
	session := s.session(ctx)
	stmts := s.statements(session)
	result := session.Exec(stmts.markSentBatchSQL, req.SentAt, req.Now, uniqueIDs, req.Owner)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != int64(len(uniqueIDs)) {
		return s.diagnoseBatchOwnershipMismatch(session, stmts, uniqueIDs)
	}
	return nil
}

// DeleteRelaySentBatch deletes claimed relay records upon successful send in a
// single primary-key DELETE statement, eliminating post-send table bloat.
func (s *GORMStore) DeleteRelaySentBatch(
	ctx context.Context,
	ids []uint64,
	req outbox.MarkSentRequest,
) error {
	ctx = NormalizeContext(ctx)

	req, err := normalizeRelayMarkSentRequest(req)
	if err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}

	uniqueIDs := deduplicateIDs(ids)
	session := s.session(ctx)
	stmts := s.statements(session)
	result := session.Exec(stmts.deleteSentBatchSQL, uniqueIDs, req.Owner)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != int64(len(uniqueIDs)) {
		return s.diagnoseBatchOwnershipMismatch(session, stmts, uniqueIDs)
	}
	return nil
}

// DeleteRelaySentBefore deletes up to limit already-sent relay rows whose
// sent_at timestamp is older than cutoff using a single SQL DELETE statement.
func (s *GORMStore) DeleteRelaySentBefore(
	ctx context.Context,
	cutoff time.Time,
	limit int,
) (int64, error) {
	ctx = NormalizeContext(ctx)
	if limit <= 0 {
		return 0, errors.New("xevent outbox relay delete limit must be > 0")
	}

	cutoff = cutoff.UTC()
	session := s.session(ctx)
	stmts := s.statements(session)
	sqlText := stmts.deleteRelayBeforeSubquery
	if s.dialect == DialectMySQL {
		sqlText = stmts.deleteRelayBeforeMySQL
	}

	result := session.Exec(sqlText, cutoff, limit)
	return result.RowsAffected, result.Error
}

// RetryRelay requeues one claimed relay record for a later attempt.
func (s *GORMStore) RetryRelay(ctx context.Context, req outbox.RetryRequest) error {
	ctx = NormalizeContext(ctx)

	req, err := normalizeRelayRetryRequest(req)
	if err != nil {
		return err
	}

	session := s.session(ctx)
	stmts := s.statements(session)
	return s.execSingleClaimedTransition(
		session,
		req.ID,
		stmts.retrySQL,
		req.NextAvailableAt,
		req.LastError,
		req.Now,
		req.ID,
		req.Owner,
	)
}

// MarkRelayFailed marks one claimed relay record as permanently failed.
func (s *GORMStore) MarkRelayFailed(ctx context.Context, req outbox.FailRequest) error {
	ctx = NormalizeContext(ctx)

	req, err := normalizeRelayFailRequest(req)
	if err != nil {
		return err
	}

	session := s.session(ctx)
	stmts := s.statements(session)
	return s.execSingleClaimedTransition(
		session,
		req.ID,
		stmts.failSQL,
		req.LastError,
		req.Now,
		req.ID,
		req.Owner,
	)
}

// AppendDebezium inserts one CDC outbox row and updates record with the
// database-assigned values.
func (s *GORMStore) AppendDebezium(ctx context.Context, record *debezium.Record) error {
	if record == nil {
		return errors.New("xevent outbox debezium record is nil")
	}
	ctx = NormalizeContext(ctx)

	stored, err := DebeziumRecordToDBRecord(*record, time.Now().UTC())
	if err != nil {
		return err
	}
	if err := s.session(ctx).Table(s.tableName).Create(&stored).Error; err != nil {
		return err
	}
	*record = ownedDBRecordToDebeziumRecord(stored)
	return nil
}

// AppendDebeziumBatch inserts multiple CDC outbox rows in a single multi-row
// INSERT statement and updates each input record in place.
func (s *GORMStore) AppendDebeziumBatch(ctx context.Context, records []*debezium.Record) error {
	if len(records) == 0 {
		return nil
	}
	for _, record := range records {
		if record == nil {
			return errors.New("xevent outbox debezium record is nil")
		}
	}
	ctx = NormalizeContext(ctx)

	now := time.Now().UTC()
	stored := make([]DBRecord, len(records))
	for i, record := range records {
		converted, err := DebeziumRecordToDBRecord(*record, now)
		if err != nil {
			return err
		}
		stored[i] = converted
	}
	if err := s.session(ctx).Table(s.tableName).Create(&stored).Error; err != nil {
		return err
	}
	for i, record := range records {
		if i < len(stored) {
			*record = ownedDBRecordToDebeziumRecord(stored[i])
		}
	}
	return nil
}

// DeleteDebeziumBefore deletes up to limit CDC rows whose created_at is older
// than cutoff using a single SQL statement, returning the number of rows deleted.
func (s *GORMStore) DeleteDebeziumBefore(
	ctx context.Context,
	cutoff time.Time,
	limit int,
) (int64, error) {
	ctx = NormalizeContext(ctx)
	if limit <= 0 {
		return 0, errors.New("xevent outbox debezium delete limit must be > 0")
	}

	cutoff = cutoff.UTC()
	session := s.session(ctx)
	stmts := s.statements(session)
	sqlText := stmts.deleteCDCBeforeSubquery
	if s.dialect == DialectMySQL {
		sqlText = stmts.deleteCDCBeforeMySQL
	}

	result := session.Exec(sqlText, cutoff, limit)
	return result.RowsAffected, result.Error
}

// CutoverRelayBacklog migrates eligible relay rows to CDC rows in batches,
// marking each source relay row as handed off using bulk INSERT and bulk UPDATE
// statements per batch. It returns the total number of rows migrated.
func (s *GORMStore) CutoverRelayBacklog(ctx context.Context, req CutoverRequest) (int64, error) {
	ctx = NormalizeContext(ctx)
	req, err := normalizeCutoverRequest(req)
	if err != nil {
		return 0, err
	}

	var total int64
	for {
		var movedThisBatch int64
		var candidatesFound bool
		err := s.session(ctx).Transaction(func(tx *gorm.DB) error {
			candidates, err := s.selectCutoverCandidates(tx, req)
			if err != nil {
				return err
			}
			if len(candidates) == 0 {
				return nil
			}
			candidatesFound = true

			cdcRecords := make([]DBRecord, len(candidates))
			candidateIDs := make([]uint64, len(candidates))
			for i, candidate := range candidates {
				cdcRecord, prepErr := PrepareCutoverDebeziumRecord(candidate, req.Now)
				if prepErr != nil {
					return prepErr
				}
				cdcRecords[i] = cdcRecord
				candidateIDs[i] = candidate.ID
			}

			result := tx.Table(s.tableName).
				Clauses(clause.OnConflict{
					Columns:   []clause.Column{{Name: "handoff_from_id"}},
					DoNothing: true,
				}).
				Create(&cdcRecords)
			if result.Error != nil {
				return result.Error
			}
			movedThisBatch += result.RowsAffected

			return tx.Table(s.tableName).
				Where("id IN ? AND mode = ? AND status IN ?", candidateIDs, ModeRelay, []string{
					string(outbox.StatusPending),
					string(outbox.StatusSending),
					relayStatusHandedOff,
				}).
				Updates(map[string]any{
					"status":      relayStatusHandedOff,
					"claim_owner": "",
					"claim_until": nil,
					"updated_at":  req.Now,
				}).Error
		})
		if err != nil {
			return total, err
		}
		if !candidatesFound {
			return total, nil
		}
		total += movedThisBatch
	}
}

// ResolveDialect returns the normalised dialect when configured is non-empty,
// otherwise auto-detects from db.
func ResolveDialect(db *gorm.DB, configured Dialect) (Dialect, error) {
	if strings.TrimSpace(string(configured)) == "" {
		return DetectDialect(db), nil
	}
	return NormalizeDialect(configured)
}

// NormalizeDialect lowercases and trims the dialect value, returning an error
// for unsupported values.
func NormalizeDialect(dialect Dialect) (Dialect, error) {
	normalized := Dialect(strings.ToLower(strings.TrimSpace(string(dialect))))
	switch normalized {
	case DialectStandard, DialectMySQL, DialectPostgres:
		return normalized, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedDialect, dialect)
	}
}

// DetectDialect inspects the GORM Dialector name and returns the matching
// Dialect constant, defaulting to DialectStandard.
func DetectDialect(db *gorm.DB) Dialect {
	if db == nil || db.Dialector == nil {
		return DialectStandard
	}

	switch strings.ToLower(strings.TrimSpace(db.Name())) {
	case "postgres", "postgresql", "pgx":
		return DialectPostgres
	case "mysql", "mariadb":
		return DialectMySQL
	default:
		return DialectStandard
	}
}

// selectCandidateIDs performs a lightweight, lock-free metadata index scan and
// filters per-partition head-of-line eligibility in Go memory.
// It returns up to req.Limit + claimCandidateBuffer partition-head IDs so
// SKIP LOCKED still fills req.Limit when a few rows are concurrently locked.
func (s *GORMStore) selectCandidateIDs(
	db *gorm.DB,
	req outbox.ClaimRequest,
) ([]uint64, error) {
	stmts := s.statements(db)
	scanLimit := min(max(req.Limit*4, minClaimScanBatchSize), maxClaimScanBatchSize)
	targetCandidates := req.Limit + claimCandidateBuffer
	if s.dialect == DialectStandard {
		targetCandidates = req.Limit
	}

	candidateIDs := make([]uint64, 0, min(targetCandidates, scanLimit))
	var blockedPartitions map[string]struct{}
	if !s.disablePartitionOrder {
		blockedPartitions = make(map[string]struct{}, scanLimit)
	}

	rows := make([]claimScanRow, 0, scanLimit)
	if err := db.Raw(stmts.scanFirstPageSQL, req.Now, scanLimit).Scan(&rows).Error; err != nil {
		return nil, err
	}
	candidateIDs = s.collectEligibleIDs(
		rows,
		req.Now,
		targetCandidates,
		blockedPartitions,
		candidateIDs,
	)

	// Only paginate when hot-partition backlog consumed the full page before
	// we gathered enough distinct eligible partition heads.
	for len(rows) == scanLimit && len(candidateIDs) < req.Limit {
		last := rows[len(rows)-1]
		rows = rows[:0]

		var err error
		if !s.disablePartitionOrder &&
			len(blockedPartitions) > 0 &&
			len(blockedPartitions) <= maxBlockedFilterKeys {
			blockedSlice := make([]string, 0, len(blockedPartitions))
			for key := range blockedPartitions {
				blockedSlice = append(blockedSlice, key)
			}
			err = db.Raw(
				stmts.scanNextPageSkipSQL,
				req.Now,
				last.AvailableAt,
				last.AvailableAt,
				last.ID,
				blockedSlice,
				scanLimit,
			).Scan(&rows).Error
		} else {
			err = db.Raw(
				stmts.scanNextPageSQL,
				req.Now,
				last.AvailableAt,
				last.AvailableAt,
				last.ID,
				scanLimit,
			).Scan(&rows).Error
		}
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			break
		}
		candidateIDs = s.collectEligibleIDs(
			rows,
			req.Now,
			targetCandidates,
			blockedPartitions,
			candidateIDs,
		)
	}

	return candidateIDs, nil
}

func (s *GORMStore) collectEligibleIDs(
	rows []claimScanRow,
	now time.Time,
	maxCandidates int,
	blockedPartitions map[string]struct{},
	dst []uint64,
) []uint64 {
	for _, row := range rows {
		if !s.disablePartitionOrder && row.PartitionKey != "" {
			if _, blocked := blockedPartitions[row.PartitionKey]; blocked {
				continue
			}
			// Record the earliest unfinished row seen for this partition key.
			// If it is currently active-sending, all subsequent pending rows in
			// this partition remain blocked in memory.
			blockedPartitions[row.PartitionKey] = struct{}{}
		}

		if !isScanRowClaimEligible(row, now) {
			continue
		}

		dst = append(dst, row.ID)
		if len(dst) >= maxCandidates {
			break
		}
	}
	return dst
}

func isScanRowClaimEligible(row claimScanRow, now time.Time) bool {
	switch row.Status {
	case string(outbox.StatusPending):
		return !row.AvailableAt.After(now)
	case string(outbox.StatusSending):
		if row.AvailableAt.After(now) {
			return false
		}
		if row.ClaimUntil == nil {
			return true
		}
		return !row.ClaimUntil.After(now)
	default:
		return false
	}
}

// claimRelayMySQL selects candidate IDs in Go and claims them via primary-key
// FOR UPDATE SKIP LOCKED + primary-key UPDATE without re-selecting payloads.
func (s *GORMStore) claimRelayMySQL(
	tx *gorm.DB,
	req outbox.ClaimRequest,
	claimUntil time.Time,
) ([]DBRecord, error) {
	ids, err := s.selectCandidateIDs(tx, req)
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	return s.claimByIDsMySQL(tx, ids, req, claimUntil)
}

func (s *GORMStore) claimByIDsMySQL(
	tx *gorm.DB,
	ids []uint64,
	req outbox.ClaimRequest,
	claimUntil time.Time,
) ([]DBRecord, error) {
	if len(ids) == 0 {
		return nil, nil
	}

	stmts := s.statements(tx)
	locked := make([]DBRecord, 0, min(len(ids), req.Limit))
	if err := tx.Raw(
		stmts.lockMySQLByIDsSQL,
		ids,
		req.Now,
		req.Now,
		req.Limit,
	).Scan(&locked).Error; err != nil {
		return nil, err
	}
	if len(locked) == 0 {
		return nil, nil
	}

	lockedIDs := recordIDs(locked)
	if err := tx.Exec(
		stmts.updateMySQLLockedSQL,
		req.Owner,
		claimUntil,
		req.Now,
		lockedIDs,
	).Error; err != nil {
		return nil, err
	}

	for i := range locked {
		locked[i].Status = string(outbox.StatusSending)
		locked[i].ClaimOwner = req.Owner
		untilCopy := claimUntil
		locked[i].ClaimUntil = &untilCopy
		locked[i].Attempts++
		locked[i].UpdatedAt = req.Now
	}
	return locked, nil
}

// claimRelayPostgres selects candidate IDs in Go and atomically locks, updates,
// and returns up to req.Limit rows by primary key in a single SQL statement.
func (s *GORMStore) claimRelayPostgres(
	tx *gorm.DB,
	req outbox.ClaimRequest,
	claimUntil time.Time,
) ([]DBRecord, error) {
	ids, err := s.selectCandidateIDs(tx, req)
	if err != nil || len(ids) == 0 {
		return nil, err
	}

	stmts := s.statements(tx)
	claimed := make([]DBRecord, 0, min(len(ids), req.Limit))
	if err := tx.Raw(
		stmts.claimPostgresByIDsSQL,
		req.Owner,
		claimUntil,
		req.Now,
		ids,
		req.Now,
		req.Now,
		req.Limit,
	).Scan(&claimed).Error; err != nil {
		return nil, err
	}

	slices.SortFunc(claimed, compareDBRecordOrder)
	return claimed, nil
}

// selectClaimCandidates executes raw SQL and scans the result into DBRecords.
func (s *GORMStore) selectClaimCandidates(
	tx *gorm.DB,
	sqlText string,
	args ...any,
) ([]DBRecord, error) {
	candidates := make([]DBRecord, 0)
	if err := tx.Raw(sqlText, args...).Scan(&candidates).Error; err != nil {
		return nil, err
	}
	return candidates, nil
}

// claimSelectedRelayRecords performs an optimistic primary-key UPDATE on the
// given IDs, returning only those rows whose status and owner match afterward.
func (s *GORMStore) claimSelectedRelayRecords(
	tx *gorm.DB,
	ids []uint64,
	req outbox.ClaimRequest,
	claimUntil time.Time,
) ([]DBRecord, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if len(ids) > req.Limit {
		ids = ids[:req.Limit]
	}

	stmts := s.statements(tx)
	result := tx.Exec(
		stmts.updateStandardSQL,
		req.Owner,
		claimUntil,
		req.Now,
		ids,
		req.Now,
		req.Now,
	)
	if result.Error != nil {
		return nil, result.Error
	}
	if result.RowsAffected == 0 {
		return nil, nil
	}

	claimed := make([]DBRecord, 0, len(ids))
	if err := tx.Raw(stmts.selectStandardSQL, ids, req.Owner).Scan(&claimed).Error; err != nil {
		return nil, err
	}
	return claimed, nil
}

func (s *GORMStore) execSingleClaimedTransition(
	session *gorm.DB,
	id uint64,
	sqlText string,
	args ...any,
) error {
	result := session.Exec(sqlText, args...)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		stmts := s.statements(session)
		var count int64
		if err := session.Raw(stmts.countRelayByIDSQL, id).Scan(&count).Error; err != nil {
			return err
		}
		if count == 0 {
			return outbox.ErrRecordNotFound
		}
		return outbox.ErrClaimNotOwned
	}
	return nil
}

func (s *GORMStore) diagnoseBatchOwnershipMismatch(
	session *gorm.DB,
	stmts *compiledSQL,
	uniqueIDs []uint64,
) error {
	var count int64
	if err := session.Raw(stmts.countRelayByIDsSQL, uniqueIDs).Scan(&count).Error; err != nil {
		return err
	}
	if count < int64(len(uniqueIDs)) {
		return outbox.ErrRecordNotFound
	}
	return outbox.ErrClaimNotOwned
}

// selectCutoverCandidates fetches up to BatchSize relay records that are
// eligible for cutover at the given time.
func (s *GORMStore) selectCutoverCandidates(tx *gorm.DB, req CutoverRequest) ([]DBRecord, error) {
	candidates := make([]DBRecord, 0, req.BatchSize)
	err := tx.Table(s.tableName).
		Where("mode = ?", ModeRelay).
		Where("available_at <= ?", req.Now).
		Where(`(
status = ? OR (
status = ? AND (claim_until IS NULL OR claim_until <= ?)
))`, outbox.StatusPending, outbox.StatusSending, req.Now).
		Order("available_at ASC").
		Order("id ASC").
		Limit(req.BatchSize).
		Find(&candidates).Error
	return candidates, err
}

func (s *GORMStore) statements(db *gorm.DB) *compiledSQL {
	s.sqlOnce.Do(func() {
		s.sql = buildCompiledSQL(s.quotedTable(db))
	})
	return &s.sql
}

func buildCompiledSQL(tbl string) compiledSQL {
	const (
		relayLit   = string(ModeRelay)
		cdcLit     = string(ModeCDC)
		pendingLit = string(outbox.StatusPending)
		sendingLit = string(outbox.StatusSending)
		sentLit    = string(outbox.StatusSent)
		failedLit  = string(outbox.StatusFailed)
	)

	eligibility := fmt.Sprintf(
		"mode = '%s' AND available_at <= ? AND (status = '%s' OR (status = '%s' AND (claim_until IS NULL OR claim_until <= ?)))",
		relayLit,
		pendingLit,
		sendingLit,
	)

	return compiledSQL{
		scanFirstPageSQL: fmt.Sprintf(
			"SELECT id, partition_key, status, available_at, claim_until FROM %s WHERE mode = '%s' AND status IN ('%s', '%s') AND available_at <= ? ORDER BY available_at ASC, id ASC LIMIT ?",
			tbl,
			relayLit,
			pendingLit,
			sendingLit,
		),
		scanNextPageSQL: fmt.Sprintf(
			"SELECT id, partition_key, status, available_at, claim_until FROM %s WHERE mode = '%s' AND status IN ('%s', '%s') AND available_at <= ? AND (available_at > ? OR (available_at = ? AND id > ?)) ORDER BY available_at ASC, id ASC LIMIT ?",
			tbl,
			relayLit,
			pendingLit,
			sendingLit,
		),
		scanNextPageSkipSQL: fmt.Sprintf(
			"SELECT id, partition_key, status, available_at, claim_until FROM %s WHERE mode = '%s' AND status IN ('%s', '%s') AND available_at <= ? AND (available_at > ? OR (available_at = ? AND id > ?)) AND partition_key NOT IN ? ORDER BY available_at ASC, id ASC LIMIT ?",
			tbl,
			relayLit,
			pendingLit,
			sendingLit,
		),

		claimPostgresByIDsSQL: fmt.Sprintf(
			"UPDATE %s SET status = '%s', claim_owner = ?, claim_until = ?, attempts = attempts + 1, updated_at = ? WHERE id IN (SELECT id FROM %s WHERE id IN ? AND %s ORDER BY available_at ASC, id ASC LIMIT ? FOR UPDATE SKIP LOCKED) RETURNING *",
			tbl,
			sendingLit,
			tbl,
			eligibility,
		),
		lockMySQLByIDsSQL: fmt.Sprintf(
			"SELECT * FROM %s WHERE id IN ? AND %s ORDER BY available_at ASC, id ASC LIMIT ? FOR UPDATE SKIP LOCKED",
			tbl,
			eligibility,
		),
		updateMySQLLockedSQL: fmt.Sprintf(
			"UPDATE %s SET status = '%s', claim_owner = ?, claim_until = ?, attempts = attempts + 1, updated_at = ? WHERE id IN ?",
			tbl,
			sendingLit,
		),
		updateStandardSQL: fmt.Sprintf(
			"UPDATE %s SET status = '%s', claim_owner = ?, claim_until = ?, attempts = attempts + 1, updated_at = ? WHERE id IN ? AND %s",
			tbl,
			sendingLit,
			eligibility,
		),
		selectStandardSQL: fmt.Sprintf(
			"SELECT * FROM %s WHERE id IN ? AND mode = '%s' AND status = '%s' AND claim_owner = ? ORDER BY available_at ASC, id ASC",
			tbl,
			relayLit,
			sendingLit,
		),

		markSentSQL: fmt.Sprintf(
			"UPDATE %s SET status = '%s', last_error = '', claim_owner = '', claim_until = NULL, sent_at = ?, updated_at = ? WHERE id = ? AND mode = '%s' AND status = '%s' AND claim_owner = ?",
			tbl,
			sentLit,
			relayLit,
			sendingLit,
		),
		markSentBatchSQL: fmt.Sprintf(
			"UPDATE %s SET status = '%s', last_error = '', claim_owner = '', claim_until = NULL, sent_at = ?, updated_at = ? WHERE id IN ? AND mode = '%s' AND status = '%s' AND claim_owner = ?",
			tbl,
			sentLit,
			relayLit,
			sendingLit,
		),
		deleteSentBatchSQL: fmt.Sprintf(
			"DELETE FROM %s WHERE id IN ? AND mode = '%s' AND status = '%s' AND claim_owner = ?",
			tbl,
			relayLit,
			sendingLit,
		),
		retrySQL: fmt.Sprintf(
			"UPDATE %s SET status = '%s', available_at = ?, last_error = ?, claim_owner = '', claim_until = NULL, sent_at = NULL, updated_at = ? WHERE id = ? AND mode = '%s' AND status = '%s' AND claim_owner = ?",
			tbl,
			pendingLit,
			relayLit,
			sendingLit,
		),
		failSQL: fmt.Sprintf(
			"UPDATE %s SET status = '%s', last_error = ?, claim_owner = '', claim_until = NULL, updated_at = ? WHERE id = ? AND mode = '%s' AND status = '%s' AND claim_owner = ?",
			tbl,
			failedLit,
			relayLit,
			sendingLit,
		),
		countRelayByIDSQL: fmt.Sprintf(
			"SELECT COUNT(*) FROM %s WHERE id = ? AND mode = '%s'",
			tbl,
			relayLit,
		),
		countRelayByIDsSQL: fmt.Sprintf(
			"SELECT COUNT(*) FROM %s WHERE id IN ? AND mode = '%s'",
			tbl,
			relayLit,
		),

		deleteCDCBeforeMySQL: fmt.Sprintf(
			"DELETE FROM %s WHERE mode = '%s' AND created_at < ? ORDER BY created_at ASC, id ASC LIMIT ?",
			tbl,
			cdcLit,
		),
		deleteCDCBeforeSubquery: fmt.Sprintf(
			"DELETE FROM %s WHERE id IN (SELECT id FROM %s WHERE mode = '%s' AND created_at < ? ORDER BY created_at ASC, id ASC LIMIT ?)",
			tbl,
			tbl,
			cdcLit,
		),
		deleteRelayBeforeMySQL: fmt.Sprintf(
			"DELETE FROM %s WHERE mode = '%s' AND status = '%s' AND sent_at < ? ORDER BY sent_at ASC, id ASC LIMIT ?",
			tbl,
			relayLit,
			sentLit,
		),
		deleteRelayBeforeSubquery: fmt.Sprintf(
			"DELETE FROM %s WHERE id IN (SELECT id FROM %s WHERE mode = '%s' AND status = '%s' AND sent_at < ? ORDER BY sent_at ASC, id ASC LIMIT ?)",
			tbl,
			tbl,
			relayLit,
			sentLit,
		),
	}
}

func compareDBRecordOrder(left, right DBRecord) int {
	if !left.AvailableAt.Equal(right.AvailableAt) {
		if left.AvailableAt.Before(right.AvailableAt) {
			return -1
		}
		return 1
	}
	switch {
	case left.ID < right.ID:
		return -1
	case left.ID > right.ID:
		return 1
	default:
		return 0
	}
}

func deduplicateIDs(ids []uint64) []uint64 {
	if len(ids) <= 1 {
		return ids
	}
	seen := make(map[uint64]struct{}, len(ids))
	unique := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	return unique
}

// normalizeRelayClaimRequest validates required fields and defaults Now to the
// current time when zero.
func normalizeRelayClaimRequest(req outbox.ClaimRequest) (outbox.ClaimRequest, error) {
	if req.Owner == "" {
		return outbox.ClaimRequest{}, errors.New("xevent outbox claim owner is required")
	}
	if req.Limit <= 0 {
		return outbox.ClaimRequest{}, errors.New("xevent outbox claim limit must be > 0")
	}
	if req.ClaimTTL <= 0 {
		return outbox.ClaimRequest{}, errors.New("xevent outbox claim ttl must be > 0")
	}
	req.Now = NormalizeTime(req.Now, time.Now)
	return req, nil
}

// NormalizeRelayClaimRequest exposes relay request normalization to package-local tests.
func NormalizeRelayClaimRequest(req outbox.ClaimRequest) (outbox.ClaimRequest, error) {
	return normalizeRelayClaimRequest(req)
}

// normalizeRelayMarkSentRequest validates owner, defaults Now and SentAt when
// zero, and normalises times to UTC.
func normalizeRelayMarkSentRequest(req outbox.MarkSentRequest) (outbox.MarkSentRequest, error) {
	if req.Owner == "" {
		return outbox.MarkSentRequest{}, errors.New("xevent outbox claim owner is required")
	}
	req.Now = NormalizeTime(req.Now, time.Now)
	if req.SentAt.IsZero() {
		req.SentAt = req.Now
	} else {
		req.SentAt = req.SentAt.UTC()
	}
	return req, nil
}

// NormalizeRelayMarkSentRequest exposes relay request normalization to package-local tests.
func NormalizeRelayMarkSentRequest(req outbox.MarkSentRequest) (outbox.MarkSentRequest, error) {
	return normalizeRelayMarkSentRequest(req)
}

// normalizeRelayRetryRequest validates owner, defaults Now and NextAvailableAt
// when zero, and normalises times to UTC.
func normalizeRelayRetryRequest(req outbox.RetryRequest) (outbox.RetryRequest, error) {
	if req.Owner == "" {
		return outbox.RetryRequest{}, errors.New("xevent outbox claim owner is required")
	}
	req.Now = NormalizeTime(req.Now, time.Now)
	if req.NextAvailableAt.IsZero() {
		req.NextAvailableAt = req.Now
	} else {
		req.NextAvailableAt = req.NextAvailableAt.UTC()
	}
	return req, nil
}

// NormalizeRelayRetryRequest exposes relay request normalization to package-local tests.
func NormalizeRelayRetryRequest(req outbox.RetryRequest) (outbox.RetryRequest, error) {
	return normalizeRelayRetryRequest(req)
}

// normalizeRelayFailRequest validates owner and defaults Now to the current time.
func normalizeRelayFailRequest(req outbox.FailRequest) (outbox.FailRequest, error) {
	if req.Owner == "" {
		return outbox.FailRequest{}, errors.New("xevent outbox claim owner is required")
	}
	req.Now = NormalizeTime(req.Now, time.Now)
	return req, nil
}

// NormalizeRelayFailRequest exposes relay request normalization to package-local tests.
func NormalizeRelayFailRequest(req outbox.FailRequest) (outbox.FailRequest, error) {
	return normalizeRelayFailRequest(req)
}

// normalizeCutoverRequest validates BatchSize and defaults Now to the current time.
func normalizeCutoverRequest(req CutoverRequest) (CutoverRequest, error) {
	if req.BatchSize <= 0 {
		return CutoverRequest{}, errors.New("xevent outbox cutover batch size must be > 0")
	}
	req.Now = NormalizeTime(req.Now, time.Now)
	return req, nil
}

// recordIDs extracts the ID from each record into a flat slice.
func recordIDs(records []DBRecord) []uint64 {
	ids := make([]uint64, 0, len(records))
	for _, record := range records {
		ids = append(ids, record.ID)
	}
	return ids
}

// quotedTable returns the dialect-quoted table name suitable for raw SQL.
func (s *GORMStore) quotedTable(tx *gorm.DB) string {
	if tx == nil || tx.Dialector == nil {
		return s.tableName
	}
	stmt := &gorm.Statement{DB: tx}
	quoted := stmt.Quote(s.tableName)
	if quoted == "" {
		return s.tableName
	}
	return quoted
}

// session returns a GORM session for the given context, preferring
// SessionFromContext when configured.
func (s *GORMStore) session(ctx context.Context) *gorm.DB {
	ctx = NormalizeContext(ctx)
	if s.sessionFromContext != nil {
		if session := s.sessionFromContext(ctx); session != nil {
			return session.WithContext(ctx)
		}
	}
	return s.db.WithContext(ctx)
}
