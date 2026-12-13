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
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/codesjoy/pkg/basic/xevent"
	"github.com/codesjoy/pkg/basic/xevent/outbox/debezium"
	outbox "github.com/codesjoy/pkg/basic/xevent/outbox/relay"
	"gorm.io/gorm"
	"gorm.io/gorm/callbacks"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

func TestRecordConversionsIsolatePayloadsAndNormalizeUTC(t *testing.T) {
	cst := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 4, 16, 12, 0, 0, 0, cst)
	claimUntil := now.Add(time.Minute)
	sentAt := now.Add(2 * time.Minute)
	handoffID := uint64(77)

	srcPayload := []byte("hello")
	relayRec := outbox.Record{
		ID:           42,
		EventType:    "order.created",
		EventID:      "evt-1",
		PartitionKey: "p1",
		Payload:      srcPayload,
		Topic:        "orders",
		ClaimUntil:   &claimUntil,
		SentAt:       &sentAt,
	}

	dbRec := RelayRecordToDBRecord(relayRec, now)
	srcPayload[0] = 'X'
	if string(dbRec.Payload) != "hello" {
		t.Fatalf("expected isolated DBRecord payload, got %q", dbRec.Payload)
	}
	if dbRec.MessageID == "" || dbRec.TableName() != DefaultTableName {
		t.Fatal("expected generated MessageID and default table name")
	}
	if dbRec.Status != string(outbox.StatusPending) {
		t.Fatalf("expected default pending status, got %q", dbRec.Status)
	}
	if dbRec.AvailableAt.Location() != time.UTC || dbRec.CreatedAt.Location() != time.UTC {
		t.Fatal("expected UTC timestamps")
	}

	roundTrip := DBRecordToRelayRecord(dbRec)
	dbRec.Payload[0] = 'Y'
	if string(roundTrip.Payload) != "hello" {
		t.Fatalf("expected isolated RelayRecord payload, got %q", roundTrip.Payload)
	}

	clonedDB := CloneDBRecord(DBRecord{
		ID:            99,
		HandoffFromID: &handoffID,
		EventType:     "evt",
		Payload:       []byte("owned"),
		Status:        string(outbox.StatusSending),
		ClaimUntil:    &claimUntil,
		SentAt:        &sentAt,
		AvailableAt:   now,
		CreatedAt:     now,
		UpdatedAt:     now,
	})
	owned := ownedDBRecordToRelayRecord(clonedDB)
	if string(owned.Payload) != "owned" || owned.ClaimUntil.Location() != time.UTC {
		t.Fatalf("unexpected owned conversion: %#v", owned)
	}
}

func TestDebeziumAndCutoverConversions(t *testing.T) {
	now := time.Date(2026, 4, 16, 12, 0, 0, 0, time.UTC)

	if _, err := DebeziumRecordToDBRecord(debezium.Record{Topic: "orders"}, now); !errors.Is(
		err,
		xevent.ErrEventTypeRequired,
	) {
		t.Fatalf("expected ErrEventTypeRequired, got %v", err)
	}
	if _, err := DebeziumRecordToDBRecord(
		debezium.Record{EventType: "order.created"},
		now,
	); !errors.Is(err, debezium.ErrTopicRequired) {
		t.Fatalf("expected ErrTopicRequired, got %v", err)
	}

	payload := []byte("cdc-payload")
	cdcDB, err := DebeziumRecordToDBRecord(debezium.Record{
		EventType:    "order.created",
		EventID:      "evt-cdc",
		PartitionKey: "k1",
		Topic:        "orders",
		Payload:      payload,
	}, now)
	if err != nil {
		t.Fatalf("DebeziumRecordToDBRecord returned error: %v", err)
	}
	payload[0] = 'Z'
	if string(cdcDB.Payload) != "cdc-payload" {
		t.Fatalf("expected isolated CDC payload, got %q", cdcDB.Payload)
	}
	if cdcDB.Mode != ModeCDC || cdcDB.MessageID == "" {
		t.Fatalf("unexpected CDC DBRecord: %#v", cdcDB)
	}

	copiedCDC := DBRecordToDebeziumRecord(cdcDB)
	ownedCDC := ownedDBRecordToDebeziumRecord(cdcDB)
	if copiedCDC.ID != cdcDB.MessageID || ownedCDC.ID != cdcDB.MessageID {
		t.Fatalf("unexpected debezium conversions: %#v / %#v", copiedCDC, ownedCDC)
	}

	if _, err := PrepareCutoverDebeziumRecord(DBRecord{ID: 5, EventType: "evt"}, now); !errors.Is(
		err,
		debezium.ErrTopicRequired,
	) {
		t.Fatalf("expected ErrTopicRequired on cutover without topic, got %v", err)
	}

	cutoverRec, err := PrepareCutoverDebeziumRecord(DBRecord{
		ID:        5,
		EventType: "order.created",
		Topic:     "orders",
		Payload:   []byte("cutover"),
	}, now)
	if err != nil {
		t.Fatalf("PrepareCutoverDebeziumRecord returned error: %v", err)
	}
	if cutoverRec.HandoffFromID == nil || *cutoverRec.HandoffFromID != 5 {
		t.Fatalf("unexpected HandoffFromID: %#v", cutoverRec.HandoffFromID)
	}
}

func TestCollectEligibleIDsGoSidePartitionScheduling(t *testing.T) {
	now := time.Date(2026, 4, 16, 12, 0, 0, 0, time.UTC)
	activeLease := now.Add(time.Minute)
	expiredLease := now.Add(-time.Minute)

	rows := []claimScanRow{
		{
			ID:           1,
			PartitionKey: "p-blocked",
			Status:       string(outbox.StatusSending),
			AvailableAt:  now.Add(-3 * time.Minute),
			ClaimUntil:   &activeLease,
		},
		{
			ID:           2,
			PartitionKey: "p-blocked",
			Status:       string(outbox.StatusPending),
			AvailableAt:  now.Add(-2 * time.Minute),
		},
		{
			ID:           3,
			PartitionKey: "p-expired",
			Status:       string(outbox.StatusSending),
			AvailableAt:  now.Add(-2 * time.Minute),
			ClaimUntil:   &expiredLease,
		},
		{
			ID:           4,
			PartitionKey: "p-expired",
			Status:       string(outbox.StatusPending),
			AvailableAt:  now.Add(-time.Minute),
		},
		{
			ID:           5,
			PartitionKey: "",
			Status:       string(outbox.StatusPending),
			AvailableAt:  now.Add(-time.Minute),
		},
		{
			ID:           6,
			PartitionKey: "",
			Status:       string(outbox.StatusSending),
			AvailableAt:  now.Add(-time.Minute),
			ClaimUntil:   nil,
		},
		{
			ID:           7,
			PartitionKey: "p-ready",
			Status:       string(outbox.StatusPending),
			AvailableAt:  now,
		},
		{
			ID:           8,
			PartitionKey: "p-ready",
			Status:       string(outbox.StatusPending),
			AvailableAt:  now,
		},
	}

	t.Run("ordered by partition (default)", func(t *testing.T) {
		store := &GORMStore{disablePartitionOrder: false}
		blocked := make(map[string]struct{})
		got := store.collectEligibleIDs(rows, now, 10, blocked, nil)
		want := []uint64{3, 5, 6, 7}
		assertEqualIDs(t, got, want)
	})

	t.Run("unordered queue fast mode", func(t *testing.T) {
		store := &GORMStore{disablePartitionOrder: true}
		got := store.collectEligibleIDs(rows, now, 10, nil, nil)
		want := []uint64{2, 3, 4, 5, 6, 7, 8}
		assertEqualIDs(t, got, want)
	})
}

func TestCompiledSQLContainsOnlySimpleFlatQueries(t *testing.T) {
	sqls := buildCompiledSQL(`"xevent_outbox_records"`)
	for _, query := range []string{
		sqls.scanFirstPageSQL,
		sqls.scanNextPageSQL,
		sqls.scanNextPageSkipSQL,
		sqls.claimPostgresByIDsSQL,
		sqls.lockMySQLByIDsSQL,
		sqls.updateMySQLLockedSQL,
		sqls.markSentBatchSQL,
		sqls.deleteSentBatchSQL,
	} {
		for _, forbidden := range []string{"ROW_NUMBER", "LATERAL", "NOT EXISTS", "WITH ", "UNION"} {
			if strings.Contains(query, forbidden) {
				t.Fatalf("expected flat/PK SQL without %q, got: %s", forbidden, query)
			}
		}
	}
}

func TestDialectNormalizationAndCutoverEligibility(t *testing.T) {
	if _, err := NewGORMStore(GORMStoreConfig{}); err == nil {
		t.Fatal("expected nil DB error")
	}

	for _, tc := range []struct {
		name string
		want Dialect
	}{
		{name: "postgres", want: DialectPostgres},
		{name: "mysql", want: DialectMySQL},
		{name: "sqlite", want: DialectStandard},
	} {
		db := &gorm.DB{Config: &gorm.Config{Dialector: stubSharedDialector{name: tc.name}}}
		store, err := NewGORMStore(GORMStoreConfig{DB: db, DisablePartitionOrder: true})
		if err != nil {
			t.Fatalf("NewGORMStore(%s) returned error: %v", tc.name, err)
		}
		if store.dialect != tc.want {
			t.Fatalf("got dialect %s, want %s", store.dialect, tc.want)
		}
	}

	if got := DetectDialect(nil); got != DialectStandard {
		t.Fatalf("expected DialectStandard for nil db, got %s", got)
	}
	if _, err := ResolveDialect(nil, "mysql"); err != nil {
		t.Fatalf("ResolveDialect returned error: %v", err)
	}
	if _, err := NormalizeDialect("oracle"); !errors.Is(err, ErrUnsupportedDialect) {
		t.Fatalf("expected ErrUnsupportedDialect, got %v", err)
	}

	now := time.Date(2026, 4, 16, 12, 0, 0, 0, time.UTC)
	future := now.Add(time.Minute)
	past := now.Add(-time.Minute)

	if IsRelayCutoverEligible(DBRecord{Mode: ModeCDC}, now) {
		t.Fatal("expected CDC record not to be cutover eligible")
	}
	if !IsRelayCutoverEligible(
		DBRecord{Mode: ModeRelay, Status: string(outbox.StatusPending), AvailableAt: now},
		now,
	) {
		t.Fatal("expected due pending record to be eligible")
	}
	if IsRelayCutoverEligible(
		DBRecord{Mode: ModeRelay, Status: string(outbox.StatusSending), AvailableAt: future},
		now,
	) {
		t.Fatal("expected future sending record not to be eligible")
	}
	if !IsRelayCutoverEligible(
		DBRecord{Mode: ModeRelay, Status: string(outbox.StatusSending), AvailableAt: now},
		now,
	) {
		t.Fatal("expected nil-claim sending record to be eligible")
	}
	if !IsRelayCutoverEligible(
		DBRecord{
			Mode:        ModeRelay,
			Status:      string(outbox.StatusSending),
			AvailableAt: now,
			ClaimUntil:  &past,
		},
		now,
	) {
		t.Fatal("expected expired sending record to be eligible")
	}
	if IsRelayCutoverEligible(
		DBRecord{Mode: ModeRelay, Status: string(outbox.StatusSent), AvailableAt: now},
		now,
	) {
		t.Fatal("expected sent record not to be eligible")
	}

	if _, err := NormalizeRelayClaimRequest(outbox.ClaimRequest{}); err == nil {
		t.Fatal("expected claim owner error")
	}
	if _, err := NormalizeRelayClaimRequest(outbox.ClaimRequest{Owner: "o"}); err == nil {
		t.Fatal("expected claim limit error")
	}
	if _, err := NormalizeRelayClaimRequest(
		outbox.ClaimRequest{Owner: "o", Limit: 1},
	); err == nil {
		t.Fatal("expected claim ttl error")
	}
	if _, err := NormalizeRelayMarkSentRequest(outbox.MarkSentRequest{}); err == nil {
		t.Fatal("expected mark sent owner error")
	}
	if _, err := NormalizeRelayRetryRequest(outbox.RetryRequest{}); err == nil {
		t.Fatal("expected retry owner error")
	}
	if _, err := NormalizeRelayFailRequest(outbox.FailRequest{}); err == nil {
		t.Fatal("expected fail owner error")
	}
	if _, err := normalizeCutoverRequest(CutoverRequest{}); err == nil {
		t.Fatal("expected cutover batch size error")
	}

	if compareDBRecordOrder(
		DBRecord{ID: 1, AvailableAt: now},
		DBRecord{ID: 2, AvailableAt: future},
	) >= 0 {
		t.Fatal("expected earlier AvailableAt to sort first")
	}
	if compareDBRecordOrder(
		DBRecord{ID: 2, AvailableAt: now},
		DBRecord{ID: 1, AvailableAt: now},
	) <= 0 {
		t.Fatal("expected higher ID to sort after")
	}
}

func TestGORMStoreOperationsAcrossDialectsWithFakeDriver(t *testing.T) {
	now := time.Date(2026, 4, 16, 14, 0, 0, 0, time.UTC)

	t.Run("append single and batch relay and debezium", func(t *testing.T) {
		state := &fakeSQLState{}
		db := openFakeGORMDB(t, "postgres", state)
		store, err := NewGORMStore(GORMStoreConfig{
			DB: db,
			SessionFromContext: func(context.Context) *gorm.DB {
				return db
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		if err := store.AppendRelay(context.Background(), nil); err == nil {
			t.Fatal("expected nil relay record error")
		}
		if err := store.AppendRelayBatch(context.Background(), nil); err != nil {
			t.Fatalf("unexpected empty batch error: %v", err)
		}
		if err := store.AppendRelayBatch(
			context.Background(),
			[]*outbox.Record{nil},
		); err == nil {
			t.Fatal("expected nil item error in AppendRelayBatch")
		}

		rec1 := &outbox.Record{EventType: "evt", Payload: []byte("1")}
		if err := store.AppendRelay(context.Background(), rec1); err != nil {
			t.Fatalf("AppendRelay returned error: %v", err)
		}
		batch := []*outbox.Record{
			{EventType: "evt", Payload: []byte("2")},
			{EventType: "evt", Payload: []byte("3")},
		}
		if err := store.AppendRelayBatch(context.Background(), batch); err != nil {
			t.Fatalf("AppendRelayBatch returned error: %v", err)
		}

		if err := store.AppendDebezium(context.Background(), nil); err == nil {
			t.Fatal("expected nil debezium record error")
		}
		if err := store.AppendDebeziumBatch(context.Background(), nil); err != nil {
			t.Fatalf("unexpected empty debezium batch error: %v", err)
		}
		if err := store.AppendDebeziumBatch(
			context.Background(),
			[]*debezium.Record{nil},
		); err == nil {
			t.Fatal("expected nil item error in AppendDebeziumBatch")
		}
		cdc1 := &debezium.Record{EventType: "evt", Topic: "orders", Payload: []byte("c1")}
		if err := store.AppendDebezium(context.Background(), cdc1); err != nil {
			t.Fatalf("AppendDebezium returned error: %v", err)
		}
		cdcBatch := []*debezium.Record{
			{EventType: "evt", Topic: "orders", Payload: []byte("c2")},
		}
		if err := store.AppendDebeziumBatch(context.Background(), cdcBatch); err != nil {
			t.Fatalf("AppendDebeziumBatch returned error: %v", err)
		}
	})

	t.Run("claim across postgres mysql and standard dialects plus pagination", func(t *testing.T) {
		for _, dialectName := range []string{"postgres", "mysql", "sqlite"} {
			activeUntil := now.Add(time.Minute)
			scanCalls := 0
			state := &fakeSQLState{
				queryFn: func(query string) (*fakeRowsData, error) {
					switch {
					case strings.HasPrefix(query, "SELECT id, partition_key"):
						scanCalls++
						if scanCalls == 1 {
							// Return a full page (64 rows) in blocked partition "hot" to trigger pagination.
							rows := make([][]driver.Value, minClaimScanBatchSize)
							rows[0] = []driver.Value{
								int64(1),
								"hot",
								string(outbox.StatusSending),
								now.Add(-time.Minute),
								activeUntil,
							}
							for i := 1; i < minClaimScanBatchSize; i++ {
								rows[i] = []driver.Value{
									int64(i + 1),
									"hot",
									string(outbox.StatusPending),
									now,
									nil,
								}
							}
							return &fakeRowsData{
								cols: []string{
									"id",
									"partition_key",
									"status",
									"available_at",
									"claim_until",
								},
								rows: rows,
							}, nil
						}
						// Second page returns 1 ready record in partition "cold".
						return &fakeRowsData{
							cols: []string{
								"id",
								"partition_key",
								"status",
								"available_at",
								"claim_until",
							},
							rows: [][]driver.Value{
								{int64(100), "cold", string(outbox.StatusPending), now, nil},
							},
						}, nil
					default:
						return &fakeRowsData{
							cols: []string{
								"id",
								"event_type",
								"event_id",
								"partition_key",
								"payload",
								"topic",
								"available_at",
								"status",
								"attempts",
								"claim_owner",
								"created_at",
								"updated_at",
							},
							rows: [][]driver.Value{{
								int64(100),
								"order.created",
								"evt-100",
								"cold",
								[]byte("ok"),
								"orders",
								now,
								string(outbox.StatusSending),
								int64(1),
								"owner-1",
								now,
								now,
							}},
						}, nil
					}
				},
				execRowsAffected: 1,
			}

			db := openFakeGORMDB(t, dialectName, state)
			store, err := NewGORMStore(GORMStoreConfig{DB: db})
			if err != nil {
				t.Fatal(err)
			}

			claimed, err := store.ClaimRelay(context.Background(), outbox.ClaimRequest{
				Owner:    "owner-1",
				Now:      now,
				ClaimTTL: time.Minute,
				Limit:    2,
			})
			if err != nil {
				t.Fatalf("ClaimRelay(%s) returned error: %v", dialectName, err)
			}
			if len(claimed) != 1 || claimed[0].ID != 100 {
				t.Fatalf("ClaimRelay(%s) unexpected claimed=%#v", dialectName, claimed)
			}
			if scanCalls < 2 {
				t.Fatalf("expected pagination scan for %s, got %d calls", dialectName, scanCalls)
			}
		}
	})

	t.Run("state transitions batch mark delete retry fail and cutover", func(t *testing.T) {
		countVal := int64(2)
		cutoverCalls := 0
		state := &fakeSQLState{
			execRowsAffected: 2,
			queryFn: func(query string) (*fakeRowsData, error) {
				if strings.HasPrefix(query, "SELECT COUNT(*)") {
					return &fakeRowsData{
						cols: []string{"count"},
						rows: [][]driver.Value{{countVal}},
					}, nil
				}
				cutoverCalls++
				if cutoverCalls == 1 {
					return &fakeRowsData{
						cols: []string{
							"id",
							"message_id",
							"mode",
							"event_type",
							"topic",
							"payload",
							"status",
							"available_at",
							"created_at",
							"updated_at",
						},
						rows: [][]driver.Value{{
							int64(10),
							"msg-10",
							string(ModeRelay),
							"order.created",
							"orders",
							[]byte("p"),
							string(outbox.StatusPending),
							now,
							now,
							now,
						}},
					}, nil
				}
				return &fakeRowsData{cols: []string{"id"}}, nil
			},
		}

		db := openFakeGORMDB(t, "mysql", state)
		store, err := NewGORMStore(GORMStoreConfig{DB: db})
		if err != nil {
			t.Fatal(err)
		}

		if err := store.MarkRelaySentBatch(
			context.Background(),
			[]uint64{10, 11},
			outbox.MarkSentRequest{Owner: "o", Now: now},
		); err != nil {
			t.Fatalf("MarkRelaySentBatch returned error: %v", err)
		}
		if err := store.MarkRelaySentBatch(
			context.Background(),
			nil,
			outbox.MarkSentRequest{Owner: "o", Now: now},
		); err != nil {
			t.Fatalf("empty MarkRelaySentBatch returned error: %v", err)
		}
		if err := store.DeleteRelaySentBatch(
			context.Background(),
			[]uint64{10, 11},
			outbox.MarkSentRequest{Owner: "o", Now: now},
		); err != nil {
			t.Fatalf("DeleteRelaySentBatch returned error: %v", err)
		}

		// Simulate ownership mismatch (RowsAffected = 0, existing count = 2 -> ErrClaimNotOwned).
		state.setRowsAffected(0)
		if err := store.MarkRelaySentBatch(
			context.Background(),
			[]uint64{10, 11},
			outbox.MarkSentRequest{Owner: "o", Now: now},
		); !errors.Is(err, outbox.ErrClaimNotOwned) {
			t.Fatalf("expected ErrClaimNotOwned, got %v", err)
		}
		if err := store.RetryRelay(
			context.Background(),
			outbox.RetryRequest{ID: 10, Owner: "o", Now: now},
		); !errors.Is(err, outbox.ErrClaimNotOwned) {
			t.Fatalf("expected ErrClaimNotOwned on RetryRelay, got %v", err)
		}
		if err := store.MarkRelayFailed(
			context.Background(),
			outbox.FailRequest{ID: 10, Owner: "o", Now: now},
		); !errors.Is(err, outbox.ErrClaimNotOwned) {
			t.Fatalf("expected ErrClaimNotOwned on MarkRelayFailed, got %v", err)
		}

		// Simulate not found (count = 0 -> ErrRecordNotFound).
		countVal = 0
		if err := store.MarkRelaySent(
			context.Background(),
			outbox.MarkSentRequest{ID: 999, Owner: "o", Now: now},
		); !errors.Is(err, outbox.ErrRecordNotFound) {
			t.Fatalf("expected ErrRecordNotFound, got %v", err)
		}
		if err := store.DeleteRelaySentBatch(
			context.Background(),
			[]uint64{999, 1000},
			outbox.MarkSentRequest{Owner: "o", Now: now},
		); !errors.Is(err, outbox.ErrRecordNotFound) {
			t.Fatalf("expected ErrRecordNotFound on DeleteRelaySentBatch, got %v", err)
		}

		state.setRowsAffected(3)
		if _, err := store.DeleteRelaySentBefore(context.Background(), now, 0); err == nil {
			t.Fatal("expected limit validation error")
		}
		if deleted, err := store.DeleteRelaySentBefore(
			context.Background(),
			now,
			50,
		); err != nil || deleted != 3 {
			t.Fatalf("DeleteRelaySentBefore got deleted=%d err=%v", deleted, err)
		}
		if _, err := store.DeleteDebeziumBefore(context.Background(), now, 0); err == nil {
			t.Fatal("expected debezium delete limit validation error")
		}
		if deleted, err := store.DeleteDebeziumBefore(
			context.Background(),
			now,
			50,
		); err != nil || deleted != 3 {
			t.Fatalf("DeleteDebeziumBefore got deleted=%d err=%v", deleted, err)
		}

		state.setRowsAffected(1)
		moved, err := store.CutoverRelayBacklog(context.Background(), CutoverRequest{
			Now:       now,
			BatchSize: 10,
		})
		if err != nil || moved != 1 {
			t.Fatalf("CutoverRelayBacklog got moved=%d err=%v", moved, err)
		}
	})
}

func BenchmarkRelayRecordToDBRecord(b *testing.B) {
	now := time.Date(2026, 4, 16, 12, 0, 0, 0, time.UTC)
	rec := outbox.Record{
		ID:           1,
		EventType:    "order.created",
		EventID:      "evt_1",
		PartitionKey: "order_1",
		Payload:      make([]byte, 256),
		Topic:        "orders",
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = RelayRecordToDBRecord(rec, now)
	}
}

func BenchmarkCollectEligibleIDs(b *testing.B) {
	now := time.Date(2026, 4, 16, 12, 0, 0, 0, time.UTC)
	rows := make([]claimScanRow, 256)
	for i := range rows {
		rows[i] = claimScanRow{
			ID:           uint64(i + 1),
			PartitionKey: "p-" + string(rune('a'+(i%32))),
			Status:       string(outbox.StatusPending),
			AvailableAt:  now,
		}
	}
	store := &GORMStore{}
	dst := make([]uint64, 0, 160)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		blocked := make(map[string]struct{}, 64)
		dst = store.collectEligibleIDs(rows, now, 128, blocked, dst[:0])
	}
}

func assertEqualIDs(t *testing.T, got, want []uint64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got IDs %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got IDs %v, want %v", got, want)
		}
	}
}

// --- Minimal stdlib database/sql/driver fake for GORM unit tests ---

var (
	fakeDriverOnce sync.Once
	fakeStates     sync.Map
	fakeSeq        atomic.Uint64
)

type fakeRowsData struct {
	cols []string
	rows [][]driver.Value
	pos  int
}

func (r *fakeRowsData) Columns() []string { return r.cols }
func (r *fakeRowsData) Close() error      { return nil }
func (r *fakeRowsData) Next(dest []driver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.pos])
	r.pos++
	return nil
}

type fakeSQLState struct {
	mu               sync.Mutex
	execRowsAffected int64
	lastInsertID     int64
	queryFn          func(query string) (*fakeRowsData, error)
}

func (s *fakeSQLState) setRowsAffected(n int64) {
	s.mu.Lock()
	s.execRowsAffected = n
	s.mu.Unlock()
}

type fakeSQLDriver struct{}

func (fakeSQLDriver) Open(dsn string) (driver.Conn, error) {
	val, ok := fakeStates.Load(dsn)
	if !ok {
		return nil, fmt.Errorf("unknown fake dsn: %s", dsn)
	}
	return &fakeSQLConn{state: val.(*fakeSQLState)}, nil
}

type fakeSQLConn struct {
	state *fakeSQLState
}

func (c *fakeSQLConn) Prepare(query string) (driver.Stmt, error) {
	return &fakeSQLStmt{conn: c, query: query}, nil
}
func (*fakeSQLConn) Close() error              { return nil }
func (*fakeSQLConn) Begin() (driver.Tx, error) { return fakeSQLTx{}, nil }

func (c *fakeSQLConn) ExecContext(
	_ context.Context,
	_ string,
	_ []driver.NamedValue,
) (driver.Result, error) {
	c.state.mu.Lock()
	c.state.lastInsertID++
	id := c.state.lastInsertID
	affected := c.state.execRowsAffected
	c.state.mu.Unlock()
	return fakeSQLResult{id: id, affected: affected}, nil
}

func (c *fakeSQLConn) QueryContext(
	_ context.Context,
	query string,
	_ []driver.NamedValue,
) (driver.Rows, error) {
	c.state.mu.Lock()
	fn := c.state.queryFn
	c.state.mu.Unlock()
	if fn != nil {
		return fn(query)
	}
	return &fakeRowsData{cols: []string{"id"}}, nil
}

type fakeSQLStmt struct {
	conn  *fakeSQLConn
	query string
}

func (*fakeSQLStmt) Close() error  { return nil }
func (*fakeSQLStmt) NumInput() int { return -1 }
func (s *fakeSQLStmt) Exec(args []driver.Value) (driver.Result, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.conn.ExecContext(context.Background(), s.query, named)
}

func (s *fakeSQLStmt) Query(args []driver.Value) (driver.Rows, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.conn.QueryContext(context.Background(), s.query, named)
}

type fakeSQLTx struct{}

func (fakeSQLTx) Commit() error   { return nil }
func (fakeSQLTx) Rollback() error { return nil }

type fakeSQLResult struct {
	id       int64
	affected int64
}

func (r fakeSQLResult) LastInsertId() (int64, error) { return r.id, nil }
func (r fakeSQLResult) RowsAffected() (int64, error) { return r.affected, nil }

func openFakeGORMDB(t *testing.T, dialectName string, state *fakeSQLState) *gorm.DB {
	t.Helper()
	fakeDriverOnce.Do(func() {
		sql.Register("xevent_shared_fake_sql", fakeSQLDriver{})
	})
	dsn := "dsn_" + strconv.FormatUint(fakeSeq.Add(1), 10)
	if state.execRowsAffected == 0 {
		state.execRowsAffected = 1
	}
	fakeStates.Store(dsn, state)
	t.Cleanup(func() { fakeStates.Delete(dsn) })

	sqlDB, err := sql.Open("xevent_shared_fake_sql", dsn)
	if err != nil {
		t.Fatalf("sql.Open returned error: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	db, err := gorm.Open(stubSharedDialector{name: dialectName, conn: sqlDB}, &gorm.Config{
		SkipDefaultTransaction: true,
	})
	if err != nil {
		t.Fatalf("gorm.Open returned error: %v", err)
	}
	return db
}

type stubSharedDialector struct {
	name string
	conn gorm.ConnPool
}

func (d stubSharedDialector) Name() string { return d.name }

func (d stubSharedDialector) Initialize(db *gorm.DB) error {
	if d.conn != nil {
		db.ConnPool = d.conn
	}
	callbacks.RegisterDefaultCallbacks(db, &callbacks.Config{})
	return nil
}

func (stubSharedDialector) Migrator(*gorm.DB) gorm.Migrator                { return nil }
func (stubSharedDialector) DataTypeOf(*schema.Field) string                { return "" }
func (stubSharedDialector) DefaultValueOf(*schema.Field) clause.Expression { return nil }

func (stubSharedDialector) BindVarTo(writer clause.Writer, _ *gorm.Statement, _ any) {
	_ = writer.WriteByte('?')
}

func (stubSharedDialector) QuoteTo(writer clause.Writer, str string) {
	_ = writer.WriteByte('"')
	_, _ = writer.WriteString(str)
	_ = writer.WriteByte('"')
}

func (stubSharedDialector) Explain(sqlText string, _ ...any) string { return sqlText }
