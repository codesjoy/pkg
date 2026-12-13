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
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/codesjoy/pkg/basic/xevent"
	"github.com/google/uuid"
)

const (
	defaultPollInterval    = time.Second
	defaultMaxPollInterval = 5 * time.Second
	defaultPollJitter      = 0.2
	defaultBatchSize       = 128
	defaultClaimTTL        = 30 * time.Second
	defaultRetryDelay      = time.Second
	defaultMaxRetryDelay   = 30 * time.Second
	defaultMaxAttempts     = 3
	defaultMaxConcurrency  = 32
)

// ErrBatchSendResultCountMismatch indicates a BatchSender returned a result
// vector whose length does not match the requested batch size.
var ErrBatchSendResultCountMismatch = errors.New(
	"xevent outbox batch sender returned mismatched result count",
)

// RelayConfig configures one local outbox relay loop.
type RelayConfig struct {
	Store        Store
	Sender       xevent.Sender
	Owner        string
	PollInterval time.Duration
	// MaxPollInterval caps adaptive exponential idle backoff when consecutive
	// polls find no records. Defaults to max(5s, PollInterval).
	MaxPollInterval time.Duration
	// PollJitter is the symmetric random jitter fraction in [0, 1) applied to
	// idle poll delays to avoid multi-replica thundering herds.
	// Zero defaults to 0.2 (±20%); negative values disable jitter.
	PollJitter float64
	BatchSize  int
	ClaimTTL   time.Duration
	RetryDelay time.Duration
	// MaxRetryDelay caps exponential retry backoff (RetryDelay * 2^(attempts-1)).
	// Defaults to max(30s, RetryDelay).
	MaxRetryDelay time.Duration
	MaxAttempts   int
	// MaxConcurrency caps concurrent Sender.Send calls when Sender does not
	// implement xevent.BatchSender. Defaults to 32.
	MaxConcurrency int
	// DeleteOnSent deletes claimed records directly upon successful delivery
	// when Store implements BatchSentDeleter, avoiding sent-row table bloat.
	DeleteOnSent bool
	Now          func() time.Time
	Logger       *slog.Logger
}

// Relay polls, claims, and sends outbox records.
type Relay struct {
	store           Store
	sender          xevent.Sender
	pollInterval    time.Duration
	maxPollInterval time.Duration
	pollJitter      float64
	batchSize       int
	claimTTL        time.Duration
	retryDelay      time.Duration
	maxRetryDelay   time.Duration
	maxAttempts     int
	maxConcurrency  int
	deleteOnSent    bool
	now             func() time.Time
	logger          *slog.Logger
	owner           string
	wakeCh          chan struct{}

	processMu sync.Mutex
}

// NewRelay creates a configured outbox relay.
// Zero-valued or nil optional fields are filled with sensible defaults.
func NewRelay(cfg RelayConfig) (*Relay, error) {
	if cfg.Store == nil {
		return nil, errors.New("xevent outbox store is nil")
	}
	if cfg.Sender == nil {
		return nil, errors.New("xevent outbox sender is nil")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.MaxPollInterval <= 0 {
		cfg.MaxPollInterval = max(defaultMaxPollInterval, cfg.PollInterval)
	} else if cfg.MaxPollInterval < cfg.PollInterval {
		cfg.MaxPollInterval = cfg.PollInterval
	}
	switch {
	case cfg.PollJitter < 0:
		cfg.PollJitter = 0
	case cfg.PollJitter == 0:
		cfg.PollJitter = defaultPollJitter
	case cfg.PollJitter >= 1:
		cfg.PollJitter = 0.5
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultBatchSize
	}
	if cfg.ClaimTTL <= 0 {
		cfg.ClaimTTL = defaultClaimTTL
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = defaultRetryDelay
	}
	if cfg.MaxRetryDelay <= 0 {
		cfg.MaxRetryDelay = max(defaultMaxRetryDelay, cfg.RetryDelay)
	} else if cfg.MaxRetryDelay < cfg.RetryDelay {
		cfg.MaxRetryDelay = cfg.RetryDelay
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = defaultMaxAttempts
	}
	if cfg.MaxConcurrency <= 0 {
		cfg.MaxConcurrency = defaultMaxConcurrency
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Owner == "" {
		cfg.Owner = uuid.NewString()
	}

	return &Relay{
		store:           cfg.Store,
		sender:          cfg.Sender,
		pollInterval:    cfg.PollInterval,
		maxPollInterval: cfg.MaxPollInterval,
		pollJitter:      cfg.PollJitter,
		batchSize:       cfg.BatchSize,
		claimTTL:        cfg.ClaimTTL,
		retryDelay:      cfg.RetryDelay,
		maxRetryDelay:   cfg.MaxRetryDelay,
		maxAttempts:     cfg.MaxAttempts,
		maxConcurrency:  cfg.MaxConcurrency,
		deleteOnSent:    cfg.DeleteOnSent,
		now:             cfg.Now,
		logger:          cfg.Logger,
		owner:           cfg.Owner,
		wakeCh:          make(chan struct{}, 1),
	}, nil
}

// Run starts the adaptive polling relay loop until ctx is canceled or a store
// error occurs. It drains immediately on start, resets its single timer after
// each cycle so Wake never causes back-to-back empty scans, and backs off with
// jitter during idle periods.
func (r *Relay) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	processed, err := r.processOnceCount(ctx)
	if err != nil {
		return err
	}

	idleStreak := 0
	if processed == 0 {
		idleStreak = 1
	}

	timer := time.NewTimer(r.nextPollDelay(idleStreak))
	defer timer.Stop()

	for {
		woken := false
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		case <-r.wakeCh:
			woken = true
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}

		// Coalesce any concurrent wake signal queued before the scan begins.
		select {
		case <-r.wakeCh:
			woken = true
		default:
		}

		processed, err = r.processOnceCount(ctx)
		if err != nil {
			return err
		}

		switch {
		case processed > 0:
			idleStreak = 0
		case woken:
			idleStreak = 1
		default:
			idleStreak++
		}

		timer.Reset(r.nextPollDelay(idleStreak))
	}
}

func (r *Relay) nextPollDelay(idleStreak int) time.Duration {
	delay := r.pollInterval
	if idleStreak > 1 && r.maxPollInterval > r.pollInterval {
		shift := min(idleStreak-1, 16)
		scaled := r.pollInterval << shift
		if scaled <= 0 || scaled > r.maxPollInterval {
			delay = r.maxPollInterval
		} else {
			delay = scaled
		}
	}

	if r.pollJitter > 0 {
		// #nosec G404 -- non-cryptographic jitter for idle relay poll backoff.
		factor := 1.0 + (rand.Float64()*2.0-1.0)*r.pollJitter
		jittered := time.Duration(float64(delay) * factor)
		if jittered > 0 {
			return jittered
		}
	}
	return delay
}

// Wake requests one immediate relay scan without blocking.
func (r *Relay) Wake() {
	select {
	case r.wakeCh <- struct{}{}:
	default:
	}
}

// ProcessOnce drains all currently claimable outbox records. It repeatedly
// claims batches until no more eligible records remain.
func (r *Relay) ProcessOnce(ctx context.Context) error {
	_, err := r.processOnceCount(ctx)
	return err
}

func (r *Relay) processOnceCount(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	r.processMu.Lock()
	defer r.processMu.Unlock()

	total := 0
	for {
		now := r.now().UTC()
		claimed, err := r.store.Claim(ctx, ClaimRequest{
			Owner:    r.owner,
			Now:      now,
			ClaimTTL: r.claimTTL,
			Limit:    r.batchSize,
		})
		if err != nil {
			return total, err
		}
		if len(claimed) == 0 {
			return total, nil
		}

		total += len(claimed)
		if err := r.processBatch(ctx, claimed); err != nil {
			return total, err
		}
	}
}

func (r *Relay) processBatch(ctx context.Context, records []Record) error {
	if bs, ok := r.sender.(xevent.BatchSender); ok {
		return r.processBatchBulk(ctx, records, bs)
	}
	return r.processBatchIndividual(ctx, records)
}

func (r *Relay) processBatchBulk(
	ctx context.Context,
	records []Record,
	bs xevent.BatchSender,
) error {
	outbounds := make([]*xevent.Outbound, len(records))
	for i := range records {
		outbounds[i] = records[i].outboundShared()
	}

	errs := bs.BatchSend(ctx, outbounds)
	if len(errs) != len(records) {
		return fmt.Errorf(
			"%w: expected %d, got %d",
			ErrBatchSendResultCountMismatch,
			len(records),
			len(errs),
		)
	}

	return r.finalizeBatch(ctx, records, errs)
}

func (r *Relay) processBatchIndividual(ctx context.Context, records []Record) error {
	errs := make([]error, len(records))
	if len(records) == 1 {
		errs[0] = r.sender.Send(ctx, records[0].outboundShared())
		return r.finalizeBatch(ctx, records, errs)
	}

	workers := min(len(records), r.maxConcurrency)
	var next atomic.Int64
	runWorker := func() {
		for {
			idx := int(next.Add(1) - 1)
			if idx >= len(records) {
				return
			}
			errs[idx] = r.sender.Send(ctx, records[idx].outboundShared())
		}
	}

	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for w := 0; w < workers-1; w++ {
		go func() {
			defer wg.Done()
			runWorker()
		}()
	}
	runWorker()
	wg.Wait()

	return r.finalizeBatch(ctx, records, errs)
}

// finalizeBatch batches all successful deliveries into a single store update
// (or delete when DeleteOnSent is enabled) and transitions failed items with
// exponential retry backoff.
func (r *Relay) finalizeBatch(ctx context.Context, records []Record, errs []error) error {
	transitionCtx := relayTransitionContext(ctx)
	now := r.now().UTC()

	sentIDs := make([]uint64, 0, len(records))
	for i, err := range errs {
		if err == nil {
			sentIDs = append(sentIDs, records[i].ID)
		}
	}

	var joinErrs []error
	if len(sentIDs) > 0 {
		if err := r.finalizeSentIDs(transitionCtx, sentIDs, now); err != nil {
			joinErrs = append(joinErrs, err)
		}
	}

	for i, err := range errs {
		if err == nil {
			continue
		}
		if handleErr := r.handleSendError(transitionCtx, records[i], now, err); handleErr != nil {
			joinErrs = append(joinErrs, handleErr)
		}
	}
	return errors.Join(joinErrs...)
}

func (r *Relay) finalizeSentIDs(ctx context.Context, sentIDs []uint64, now time.Time) error {
	if r.deleteOnSent {
		if deleter, ok := r.store.(BatchSentDeleter); ok {
			return deleter.DeleteSentBatch(ctx, sentIDs, MarkSentRequest{
				Owner:  r.owner,
				Now:    now,
				SentAt: now,
			})
		}
	}

	if len(sentIDs) > 1 {
		if marker, ok := r.store.(BatchSentMarker); ok {
			return marker.MarkSentBatch(ctx, sentIDs, MarkSentRequest{
				Owner:  r.owner,
				Now:    now,
				SentAt: now,
			})
		}
	}

	var joinErrs []error
	for _, id := range sentIDs {
		if err := r.store.MarkSent(ctx, MarkSentRequest{
			ID:     id,
			Owner:  r.owner,
			Now:    now,
			SentAt: now,
		}); err != nil {
			joinErrs = append(joinErrs, err)
		}
	}
	return errors.Join(joinErrs...)
}

func (r *Relay) handleSendError(
	ctx context.Context,
	record Record,
	now time.Time,
	sendErr error,
) error {
	if record.Attempts < r.maxAttempts {
		delay := r.retryBackoff(record.Attempts)
		retryErr := r.store.Retry(ctx, RetryRequest{
			ID:              record.ID,
			Owner:           r.owner,
			Now:             now,
			NextAvailableAt: now.Add(delay),
			LastError:       sendErr.Error(),
		})
		if retryErr == nil {
			r.logger.Warn(
				"xevent outbox send failed; scheduled retry",
				"record_id", record.ID,
				"event_type", record.EventType,
				"attempts", record.Attempts,
				"retry_in", delay,
				"error", sendErr.Error(),
			)
			return nil
		}
		return errors.Join(sendErr, retryErr)
	}

	failErr := r.store.MarkFailed(ctx, FailRequest{
		ID:        record.ID,
		Owner:     r.owner,
		Now:       now,
		LastError: sendErr.Error(),
	})
	if failErr == nil {
		r.logger.Error(
			"xevent outbox send failed permanently",
			"record_id", record.ID,
			"event_type", record.EventType,
			"attempts", record.Attempts,
			"error", sendErr.Error(),
		)
		return nil
	}
	return errors.Join(sendErr, failErr)
}

func (r *Relay) retryBackoff(attempts int) time.Duration {
	if attempts <= 1 || r.maxRetryDelay <= r.retryDelay {
		return r.retryDelay
	}
	shift := min(attempts-1, 30)
	delay := r.retryDelay << shift
	if delay <= 0 || delay > r.maxRetryDelay {
		return r.maxRetryDelay
	}
	return delay
}

func (r Record) outbound() *xevent.Outbound {
	return &xevent.Outbound{
		EventType:    r.EventType,
		EventID:      r.EventID,
		PartitionKey: r.PartitionKey,
		Payload:      cloneBytes(r.Payload),
		Topic:        r.Topic,
	}
}

// outboundShared constructs an Outbound sharing r.Payload for internal Relay
// dispatch where r was freshly returned by Store.Claim and is discarded after send.
func (r Record) outboundShared() *xevent.Outbound {
	return &xevent.Outbound{
		EventType:    r.EventType,
		EventID:      r.EventID,
		PartitionKey: r.PartitionKey,
		Payload:      r.Payload,
		Topic:        r.Topic,
	}
}

func relayTransitionContext(ctx context.Context) context.Context {
	if ctx == nil || ctx.Err() != nil {
		return context.Background()
	}
	return ctx
}
