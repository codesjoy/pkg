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

package lock

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/codesjoy/pkg/basic/xredis/internal/xutil"
)

// Locker coordinates lock acquisition against Redis.
type Locker struct {
	client   redis.UniversalClient
	cfg      Config
	strategy lockStrategy
}

// New creates a locker backed by redis.UniversalClient.
func New(client redis.UniversalClient, cfg Config) (*Locker, error) {
	if xutil.IsNil(client) {
		return nil, ErrNilClient
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	strategy, err := newLockStrategy(client, cfg)
	if err != nil {
		return nil, err
	}

	return &Locker{client: client, cfg: cfg, strategy: strategy}, nil
}

// TryAcquire tries to obtain a lock once.
func (l *Locker) TryAcquire(
	ctx context.Context,
	key string,
	ttl time.Duration,
	opts ...AcquireOption,
) (*Lease, error) {
	if err := l.validateAcquireInput(key, ttl); err != nil {
		return nil, err
	}

	acquireCfg, err := buildAcquireConfig(ttl, opts)
	if err != nil {
		return nil, err
	}

	token, err := newToken()
	if err != nil {
		return nil, err
	}

	return l.tryAcquireWithToken(ctx, key, l.prefixedKey(key), ttl, token, acquireCfg)
}

// Acquire keeps retrying until the lock is obtained or ctx is done.
func (l *Locker) Acquire(
	ctx context.Context,
	key string,
	ttl time.Duration,
	opts ...AcquireOption,
) (*Lease, error) {
	if err := l.validateAcquireInput(key, ttl); err != nil {
		return nil, err
	}

	acquireCfg, err := buildAcquireConfig(ttl, opts)
	if err != nil {
		return nil, err
	}

	token, err := newToken()
	if err != nil {
		return nil, err
	}
	fullKey := l.prefixedKey(key)

	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	// Retry loop: keep trying until success, context cancellation, or a non-ErrNotObtained error.
	for {
		lease, err := l.tryAcquireWithToken(ctx, key, fullKey, ttl, token, acquireCfg)
		if !errors.Is(err, ErrNotObtained) {
			return lease, err
		}

		delay := l.retryDelay()
		if delay <= 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
				continue
			}
		}

		if timer == nil {
			timer = time.NewTimer(delay)
		} else {
			timer.Reset(delay)
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// tryAcquireWithToken performs a single acquisition attempt using precomputed
// key and token values, deferring Lease allocation until acquisition succeeds.
func (l *Locker) tryAcquireWithToken(
	ctx context.Context,
	key string,
	fullKey string,
	ttl time.Duration,
	token string,
	acquireCfg acquireConfig,
) (*Lease, error) {
	if err := l.strategy.tryAcquire(ctx, fullKey, token, ttl); err != nil {
		return nil, err
	}

	lease := newLease(l, key, fullKey, ttl, token)
	if !acquireCfg.autoRenew {
		return lease, nil
	}

	if err := lease.startAutoRenew(acquireCfg.autoRenewInterval); err != nil {
		_ = lease.Release(context.Background())
		return nil, err
	}

	return lease, nil
}

// newLease constructs a Lease with an open done channel.
func newLease(
	locker *Locker,
	key string,
	fullKey string,
	ttl time.Duration,
	token string,
) *Lease {
	return &Lease{
		locker:  locker,
		key:     key,
		fullKey: fullKey,
		ttl:     ttl,
		token:   token,
		done:    make(chan struct{}),
	}
}

// newLockStrategy selects single-node or Redlock strategy based on config.
func newLockStrategy(client redis.UniversalClient, cfg Config) (lockStrategy, error) {
	if cfg.Redlock == nil {
		return &singleNodeStrategy{client: client}, nil
	}
	return newRedlockStrategy(client, *cfg.Redlock), nil
}

// validateAcquireInput checks that the locker, key, and ttl are valid.
func (l *Locker) validateAcquireInput(key string, ttl time.Duration) error {
	if l == nil || l.strategy == nil {
		return ErrNilClient
	}
	if key == "" {
		return ErrEmptyKey
	}
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	return nil
}

// prefixedKey prepends the configured prefix to the user-supplied key.
func (l *Locker) prefixedKey(key string) string {
	return l.cfg.Prefix + key
}

// retryDelay returns the configured retry interval plus a random jitter.
func (l *Locker) retryDelay() time.Duration {
	return l.cfg.RetryInterval + randomDuration(l.cfg.RetryJitter)
}

// AcquireOption customizes one acquire attempt.
type AcquireOption func(*acquireConfig) error

type acquireConfig struct {
	autoRenew         bool
	autoRenewInterval time.Duration
	intervalSet       bool
}

// WithAutoRenew enables background auto-renew with the default interval `ttl / 3`.
func WithAutoRenew() AcquireOption {
	return func(cfg *acquireConfig) error {
		if cfg == nil {
			return nil
		}
		cfg.autoRenew = true
		return nil
	}
}

// WithAutoRenewInterval enables background auto-renew with an explicit interval.
func WithAutoRenewInterval(interval time.Duration) AcquireOption {
	return func(cfg *acquireConfig) error {
		if cfg == nil {
			return nil
		}
		cfg.autoRenew = true
		cfg.autoRenewInterval = interval
		cfg.intervalSet = true
		return nil
	}
}

// buildAcquireConfig applies AcquireOptions and resolves the auto-renew interval.
func buildAcquireConfig(ttl time.Duration, opts []AcquireOption) (acquireConfig, error) {
	cfg := acquireConfig{}

	for idx, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return acquireConfig{}, fmt.Errorf("apply acquire option #%d: %w", idx, err)
		}
	}

	if !cfg.autoRenew {
		return cfg, nil
	}

	if !cfg.intervalSet {
		cfg.autoRenewInterval = ttl / 3
	}
	if cfg.autoRenewInterval <= 0 || cfg.autoRenewInterval >= ttl {
		return acquireConfig{}, ErrInvalidKeepAliveInterval
	}

	return cfg, nil
}

// newToken generates a cryptographically random hex token for lock ownership.
func newToken() (string, error) {
	var buf [16]byte
	if _, err := cryptorand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

// randomDuration returns a uniformly random duration in [0, max].
func randomDuration(maxDuration time.Duration) time.Duration {
	if maxDuration <= 0 {
		return 0
	}
	// #nosec G404 -- non-cryptographic jitter for lock retry backoff.
	return time.Duration(rand.Int64N(maxDuration.Nanoseconds() + 1))
}
