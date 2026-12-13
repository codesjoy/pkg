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

package debezium

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/codesjoy/pkg/basic/xevent"
	"github.com/google/uuid"
)

// defaultTableName is the physical table used when no override is provided.
const defaultTableName = "xevent_outbox_records"

// ErrTopicRequired indicates the final Kafka topic is missing.
var ErrTopicRequired = errors.New("xevent outbox debezium topic is required")

// Record is the append-only outbox row consumed by Debezium.
type Record struct {
	// Identity: logical message identifier.
	ID string `gorm:"column:message_id;size:36;not null;default:''"`

	// Event metadata: describes the domain event and its routing.
	Topic        string `gorm:"size:255;not null;index"`
	PartitionKey string `gorm:"size:255;not null;default:''"`
	EventType    string `gorm:"size:255;not null"`
	EventID      string `gorm:"size:255;not null;default:''"`

	// Payload: the serialised event body.
	Payload []byte `gorm:"not null"`

	// Timestamps: lifecycle milestones.
	CreatedAt time.Time `gorm:"not null;index"`
}

// TableName returns the default Debezium outbox table name.
func (Record) TableName() string {
	return defaultTableName
}

// Store persists insert-only Debezium outbox rows.
type Store interface {
	Append(context.Context, *Record) error
}

// BatchAppender is an optional Store extension that persists multiple CDC
// outbox rows in a single storage operation.
type BatchAppender interface {
	AppendBatch(ctx context.Context, records []*Record) error
}

// AppendOptions configures Debezium outbox appends.
type AppendOptions struct {
	// Topic provides a fallback topic when the outbound does not carry one.
	Topic string
}

// AppendEvent encodes one xevent.Event and appends it into a Debezium outbox
// table. The final topic must be known before the row is inserted.
func AppendEvent(
	ctx context.Context,
	store Store,
	event xevent.Event,
	opts AppendOptions,
) (*Record, error) {
	if store == nil {
		return nil, errors.New("xevent outbox debezium store is nil")
	}

	outbound, err := xevent.Encode(event)
	if err != nil {
		return nil, err
	}

	record, err := newRecord(outbound, opts, false)
	if err != nil {
		return nil, err
	}

	if err := store.Append(ctx, record); err != nil {
		return nil, err
	}
	return record, nil
}

// AppendEvents encodes multiple xevent.Event values and appends them into a
// Debezium outbox store, using BatchAppender when implemented.
func AppendEvents(
	ctx context.Context,
	store Store,
	opts AppendOptions,
	events ...xevent.Event,
) ([]*Record, error) {
	if store == nil {
		return nil, errors.New("xevent outbox debezium store is nil")
	}
	if len(events) == 0 {
		return nil, nil
	}

	records := make([]*Record, len(events))
	for i, event := range events {
		outbound, err := xevent.Encode(event)
		if err != nil {
			return nil, err
		}
		record, err := newRecord(outbound, opts, false)
		if err != nil {
			return nil, err
		}
		records[i] = record
	}

	if batchStore, ok := store.(BatchAppender); ok {
		if err := batchStore.AppendBatch(ctx, records); err != nil {
			return nil, err
		}
		return records, nil
	}

	for _, record := range records {
		if err := store.Append(ctx, record); err != nil {
			return nil, err
		}
	}
	return records, nil
}

// NewRecord converts one outbound payload into an append-only Debezium row.
func NewRecord(outbound *xevent.Outbound, opts AppendOptions) (*Record, error) {
	return newRecord(outbound, opts, true)
}

func newRecord(outbound *xevent.Outbound, opts AppendOptions, copyPayload bool) (*Record, error) {
	if outbound == nil {
		return nil, xevent.ErrNilOutbound
	}
	if outbound.EventType == "" {
		return nil, xevent.ErrEventTypeRequired
	}

	topic := strings.TrimSpace(outbound.Topic)
	if topic == "" {
		topic = strings.TrimSpace(opts.Topic)
	}
	if topic == "" {
		return nil, ErrTopicRequired
	}

	payload := outbound.Payload
	if copyPayload {
		payload = cloneBytes(payload)
	}

	return &Record{
		ID:           uuid.NewString(),
		Topic:        topic,
		PartitionKey: outbound.PartitionKey,
		EventType:    outbound.EventType,
		EventID:      outbound.EventID,
		Payload:      payload,
	}, nil
}

// prepareStoredRecord deep-copies the record and fills in zero-valued fields
// (ID, CreatedAt) with sensible defaults.
func prepareStoredRecord(record Record, now time.Time) Record {
	stored := cloneRecord(record)
	if strings.TrimSpace(stored.ID) == "" {
		stored.ID = uuid.NewString()
	}
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = now.UTC()
	} else {
		stored.CreatedAt = stored.CreatedAt.UTC()
	}
	return stored
}

// cloneRecord returns a deep copy of the record with Payload duplicated and
// timestamps normalised to UTC.
func cloneRecord(record Record) Record {
	cloned := record
	cloned.Payload = cloneBytes(record.Payload)
	if !record.CreatedAt.IsZero() {
		cloned.CreatedAt = record.CreatedAt.UTC()
	}
	return cloned
}

// cloneBytes returns a shallow-independent copy of src.
func cloneBytes(src []byte) []byte {
	return bytes.Clone(src)
}
