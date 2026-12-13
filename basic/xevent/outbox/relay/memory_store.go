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

package outbox

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

// MemoryStore is an in-memory Store implementation useful for tests and local flows.
type MemoryStore struct {
	mu         sync.Mutex
	nextID     uint64
	records    map[uint64]Record
	unfinished map[uint64]struct{}
}

var (
	_ Store            = (*MemoryStore)(nil)
	_ BatchAppender    = (*MemoryStore)(nil)
	_ BatchSentMarker  = (*MemoryStore)(nil)
	_ BatchSentDeleter = (*MemoryStore)(nil)
)

// NewMemoryStore creates a new in-memory outbox store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		records:    make(map[uint64]Record),
		unfinished: make(map[uint64]struct{}),
	}
}

// Append stores one record in memory.
func (s *MemoryStore) Append(ctx context.Context, record *Record) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if record == nil {
		return errors.New("xevent outbox record is nil")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.ensureMapsLocked()
	stored := s.storeOneLocked(*record, time.Now().UTC())
	*record = cloneRecord(stored)
	return nil
}

// AppendBatch stores multiple records in memory under a single lock acquisition.
func (s *MemoryStore) AppendBatch(ctx context.Context, records []*Record) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}
	for _, record := range records {
		if record == nil {
			return errors.New("xevent outbox record is nil")
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.ensureMapsLocked()
	now := time.Now().UTC()
	for _, record := range records {
		stored := s.storeOneLocked(*record, now)
		*record = cloneRecord(stored)
	}
	return nil
}

func (s *MemoryStore) storeOneLocked(input Record, now time.Time) Record {
	stored := prepareStoredRecord(input, now)
	if stored.ID == 0 {
		s.nextID++
		stored.ID = s.nextID
	} else if stored.ID > s.nextID {
		s.nextID = stored.ID
	}

	s.records[stored.ID] = stored
	if isUnfinished(stored) {
		s.unfinished[stored.ID] = struct{}{}
	} else {
		delete(s.unfinished, stored.ID)
	}
	return stored
}

// Claim reserves one batch of eligible records in O(N_unfinished) time.
func (s *MemoryStore) Claim(ctx context.Context, req ClaimRequest) ([]Record, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	req, err := normalizeClaimRequest(req)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.unfinished) == 0 {
		return nil, nil
	}

	candidates := s.claimCandidatesLocked(req)
	if len(candidates) == 0 {
		return nil, nil
	}

	sort.Slice(candidates, func(i, j int) bool {
		return recordOrderLess(candidates[i], candidates[j])
	})
	if len(candidates) > req.Limit {
		candidates = candidates[:req.Limit]
	}

	claimed := make([]Record, 0, len(candidates))
	claimUntil := req.Now.Add(req.ClaimTTL).UTC()
	for _, record := range candidates {
		record = claimRecord(record, req.Owner, claimUntil, req.Now)
		s.records[record.ID] = record
		s.unfinished[record.ID] = struct{}{}
		claimed = append(claimed, cloneRecord(record))
	}

	return claimed, nil
}

// MarkSent marks one claimed record as sent.
func (s *MemoryStore) MarkSent(ctx context.Context, req MarkSentRequest) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	req, err := normalizeMarkSentRequest(req)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.updateClaimedRecordLocked(req.ID, req.Owner, func(record *Record) {
		record.Status = StatusSent
		record.LastError = ""
		record.ClaimOwner = ""
		record.ClaimUntil = nil
		record.SentAt = &req.SentAt
		record.UpdatedAt = req.Now
		delete(s.unfinished, record.ID)
	})
}

// MarkSentBatch marks multiple claimed records as sent atomically under one lock.
func (s *MemoryStore) MarkSentBatch(
	ctx context.Context,
	ids []uint64,
	req MarkSentRequest,
) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	req, err := normalizeMarkSentRequest(req)
	if err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, id := range ids {
		if _, err := s.claimedRecordLocked(id, req.Owner); err != nil {
			return err
		}
	}
	for _, id := range ids {
		record := s.records[id]
		record.Status = StatusSent
		record.LastError = ""
		record.ClaimOwner = ""
		record.ClaimUntil = nil
		sentAt := req.SentAt
		record.SentAt = &sentAt
		record.UpdatedAt = req.Now
		s.records[id] = record
		delete(s.unfinished, id)
	}
	return nil
}

// DeleteSentBatch deletes multiple claimed records atomically under one lock.
func (s *MemoryStore) DeleteSentBatch(
	ctx context.Context,
	ids []uint64,
	req MarkSentRequest,
) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	req, err := normalizeMarkSentRequest(req)
	if err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, id := range ids {
		if _, err := s.claimedRecordLocked(id, req.Owner); err != nil {
			return err
		}
	}
	for _, id := range ids {
		delete(s.records, id)
		delete(s.unfinished, id)
	}
	return nil
}

// Retry requeues one claimed record for a later attempt.
func (s *MemoryStore) Retry(ctx context.Context, req RetryRequest) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	req, err := normalizeRetryRequest(req)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.ensureMapsLocked()
	return s.updateClaimedRecordLocked(req.ID, req.Owner, func(record *Record) {
		record.Status = StatusPending
		record.LastError = req.LastError
		record.ClaimOwner = ""
		record.ClaimUntil = nil
		record.SentAt = nil
		record.AvailableAt = req.NextAvailableAt
		record.UpdatedAt = req.Now
		s.unfinished[record.ID] = struct{}{}
	})
}

// MarkFailed marks one claimed record as failed.
func (s *MemoryStore) MarkFailed(ctx context.Context, req FailRequest) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	req, err := normalizeFailRequest(req)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.updateClaimedRecordLocked(req.ID, req.Owner, func(record *Record) {
		record.Status = StatusFailed
		record.LastError = req.LastError
		record.ClaimOwner = ""
		record.ClaimUntil = nil
		record.UpdatedAt = req.Now
		delete(s.unfinished, record.ID)
	})
}

func (s *MemoryStore) ensureMapsLocked() {
	if s.records == nil {
		s.records = make(map[uint64]Record)
	}
	if s.unfinished == nil {
		s.unfinished = make(map[uint64]struct{})
	}
}

// claimCandidatesLocked returns all due unordered records (PartitionKey == "")
// plus the earliest unfinished record per non-empty partition key when eligible.
func (s *MemoryStore) claimCandidatesLocked(req ClaimRequest) []Record {
	var earliestByPartition map[string]Record
	var candidates []Record

	for id := range s.unfinished {
		record, ok := s.records[id]
		if !ok || !isUnfinished(record) {
			delete(s.unfinished, id)
			continue
		}
		// Future delayed records can never precede or block an already-due record
		// under (AvailableAt ASC, ID ASC) ordering.
		if record.AvailableAt.After(req.Now) {
			continue
		}

		if record.PartitionKey == "" {
			if isClaimEligible(record, req.Now) {
				candidates = append(candidates, record)
			}
			continue
		}

		if earliestByPartition == nil {
			earliestByPartition = make(map[string]Record, min(len(s.unfinished), req.Limit*2))
		}
		current, exists := earliestByPartition[record.PartitionKey]
		if !exists || recordOrderLess(record, current) {
			earliestByPartition[record.PartitionKey] = record
		}
	}

	for _, record := range earliestByPartition {
		if isClaimEligible(record, req.Now) {
			candidates = append(candidates, record)
		}
	}
	return candidates
}

func claimRecord(record Record, owner string, claimUntil time.Time, now time.Time) Record {
	record.Status = StatusSending
	record.ClaimOwner = owner
	record.ClaimUntil = &claimUntil
	record.Attempts++
	record.UpdatedAt = now
	return record
}

func (s *MemoryStore) updateClaimedRecordLocked(
	id uint64,
	owner string,
	update func(*Record),
) error {
	record, err := s.claimedRecordLocked(id, owner)
	if err != nil {
		return err
	}
	update(&record)
	s.records[record.ID] = record
	return nil
}

func (s *MemoryStore) claimedRecordLocked(id uint64, owner string) (Record, error) {
	record, ok := s.records[id]
	if !ok {
		return Record{}, ErrRecordNotFound
	}
	if record.Status != StatusSending || record.ClaimOwner != owner {
		return Record{}, ErrClaimNotOwned
	}
	return record, nil
}

func isUnfinished(record Record) bool {
	return record.Status == StatusPending || record.Status == StatusSending
}

func isClaimEligible(record Record, now time.Time) bool {
	switch record.Status {
	case StatusPending:
		return !record.AvailableAt.After(now)
	case StatusSending:
		if record.AvailableAt.After(now) {
			return false
		}
		if record.ClaimUntil == nil {
			return true
		}
		return !record.ClaimUntil.After(now)
	default:
		return false
	}
}

func recordOrderLess(left Record, right Record) bool {
	if !left.AvailableAt.Equal(right.AvailableAt) {
		return left.AvailableAt.Before(right.AvailableAt)
	}
	return left.ID < right.ID
}
