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
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// lockStrategy abstracts lock operations for single-node and Redlock modes.
type lockStrategy interface {
	tryAcquire(ctx context.Context, fullKey, token string, ttl time.Duration) error
	release(ctx context.Context, fullKey, token string) error
	refresh(ctx context.Context, fullKey, token string, ttl time.Duration) error
}

// singleNodeStrategy delegates lock operations to a single Redis node.
type singleNodeStrategy struct {
	client redis.UniversalClient
}

// tryAcquire uses SET NX to atomically set the key only if it does not exist.
func (s *singleNodeStrategy) tryAcquire(
	ctx context.Context,
	fullKey, token string,
	ttl time.Duration,
) error {
	obtained, err := s.client.SetNX(ctx, fullKey, token, ttl).Result()
	if err != nil {
		return err
	}
	if !obtained {
		return ErrNotObtained
	}
	return nil
}

// release runs a Lua script that deletes the key only if the token matches.
func (s *singleNodeStrategy) release(ctx context.Context, fullKey, token string) error {
	deleted, err := releaseScript.Run(ctx, s.client, []string{fullKey}, token).Int64()
	if err != nil {
		return err
	}
	if deleted == 0 {
		return ErrLockNotHeld
	}
	return nil
}

// refresh runs a Lua script that extends the TTL only if the token matches.
func (s *singleNodeStrategy) refresh(
	ctx context.Context,
	fullKey, token string,
	ttl time.Duration,
) error {
	extended, err := refreshScript.Run(
		ctx,
		s.client,
		[]string{fullKey},
		token,
		ttl.Milliseconds(),
	).Int64()
	if err != nil {
		return err
	}
	if extended == 0 {
		return ErrLockNotHeld
	}
	return nil
}

// redlockStrategy implements the Redlock algorithm across multiple Redis nodes.
type redlockStrategy struct {
	nodes          []redis.UniversalClient
	quorum         int
	perNodeTimeout time.Duration
	clockDrift     time.Duration
}

// newRedlockStrategy builds a Redlock strategy with the primary node plus peers.
func newRedlockStrategy(primary redis.UniversalClient, cfg RedlockConfig) *redlockStrategy {
	nodes := make([]redis.UniversalClient, 0, 1+len(cfg.Peers))
	nodes = append(nodes, primary)
	nodes = append(nodes, cfg.Peers...)

	return &redlockStrategy{
		nodes:          nodes,
		quorum:         len(nodes)/2 + 1,
		perNodeTimeout: cfg.PerNodeTimeout,
		clockDrift:     cfg.ClockDrift,
	}
}

// tryAcquire attempts to acquire the lock on a quorum of nodes and checks
// that the remaining validity is positive after accounting for elapsed time
// and clock drift. Only nodes that actually succeeded are rolled back on failure.
func (s *redlockStrategy) tryAcquire(
	ctx context.Context,
	fullKey, token string,
	ttl time.Duration,
) error {
	startedAt := time.Now()
	attemptCtx, cancelAttempt := context.WithCancel(ctx)
	defer cancelAttempt()

	var (
		wg          sync.WaitGroup
		mu          sync.Mutex
		acquiredBuf [8]redis.UniversalClient
		acquired    = acquiredBuf[:0]
		failures    int
	)
	maxFailures := len(s.nodes) - s.quorum

	for _, node := range s.nodes {
		wg.Add(1)
		go func(client redis.UniversalClient) {
			defer wg.Done()

			opCtx, cancel := context.WithTimeout(attemptCtx, s.perNodeTimeout)
			defer cancel()

			ok, err := client.SetNX(opCtx, fullKey, token, ttl).Result()
			mu.Lock()
			if err == nil && ok {
				acquired = append(acquired, client)
				mu.Unlock()
				return
			}
			failures++
			quorumImpossible := failures > maxFailures
			mu.Unlock()

			if quorumImpossible {
				cancelAttempt()
			}
		}(node)
	}

	wg.Wait()
	elapsed := time.Since(startedAt)
	validity := ttl - elapsed - s.clockDrift

	if len(acquired) >= s.quorum && validity > 0 {
		return nil
	}

	if len(acquired) > 0 {
		s.cleanupNodes(acquired, fullKey, token)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrNotObtained
}

// release runs the release Lua script on all nodes and requires quorum success.
func (s *redlockStrategy) release(ctx context.Context, fullKey, token string) error {
	keys := []string{fullKey}
	successCount := s.runOnNodes(
		ctx,
		s.nodes,
		false,
		func(opCtx context.Context, client redis.UniversalClient) bool {
			deleted, err := releaseScript.Run(opCtx, client, keys, token).Int64()
			return err == nil && deleted == 1
		},
	)
	if successCount < s.quorum {
		return ErrLockNotHeld
	}
	return nil
}

// refresh runs the refresh Lua script on all nodes and requires quorum success.
func (s *redlockStrategy) refresh(
	ctx context.Context,
	fullKey, token string,
	ttl time.Duration,
) error {
	keys := []string{fullKey}
	ttlMs := ttl.Milliseconds()
	successCount := s.runOnNodes(
		ctx,
		s.nodes,
		true,
		func(opCtx context.Context, client redis.UniversalClient) bool {
			extended, err := refreshScript.Run(opCtx, client, keys, token, ttlMs).Int64()
			return err == nil && extended == 1
		},
	)
	if successCount < s.quorum {
		return ErrLockNotHeld
	}
	return nil
}

// cleanupNodes rolls back a failed acquire by releasing the lock only on
// the subset of nodes where SetNX actually succeeded.
func (s *redlockStrategy) cleanupNodes(
	nodes []redis.UniversalClient,
	fullKey, token string,
) {
	if len(nodes) == 0 {
		return
	}
	keys := []string{fullKey}
	if len(nodes) == 1 {
		opCtx, cancel := context.WithTimeout(context.Background(), s.perNodeTimeout)
		defer cancel()
		_, _ = releaseScript.Run(opCtx, nodes[0], keys, token).Int64()
		return
	}
	s.runOnNodes(
		context.Background(),
		nodes,
		false,
		func(opCtx context.Context, client redis.UniversalClient) bool {
			deleted, err := releaseScript.Run(opCtx, client, keys, token).Int64()
			return err == nil && deleted == 1
		},
	)
}

// runOnNodes runs fn concurrently on target nodes with per-node timeouts
// and returns the number of successful results. When fastFailQuorum is true,
// remaining slow operations are canceled once quorum becomes unreachable.
func (s *redlockStrategy) runOnNodes(
	ctx context.Context,
	nodes []redis.UniversalClient,
	fastFailQuorum bool,
	fn func(context.Context, redis.UniversalClient) bool,
) int {
	attemptCtx := ctx
	var cancelAttempt context.CancelFunc
	if fastFailQuorum {
		attemptCtx, cancelAttempt = context.WithCancel(ctx)
		defer cancelAttempt()
	}

	var (
		wg          sync.WaitGroup
		mu          sync.Mutex
		success     int
		failures    int
		maxFailures = len(nodes) - s.quorum
	)

	for _, node := range nodes {
		wg.Add(1)
		go func(client redis.UniversalClient) {
			defer wg.Done()

			opCtx, cancel := context.WithTimeout(attemptCtx, s.perNodeTimeout)
			defer cancel()

			ok := fn(opCtx, client)
			mu.Lock()
			if ok {
				success++
				mu.Unlock()
				return
			}
			failures++
			abort := fastFailQuorum && failures > maxFailures
			mu.Unlock()

			if abort {
				cancelAttempt()
			}
		}(node)
	}

	wg.Wait()
	return success
}

// releaseScript atomically deletes the key only when the stored token matches,
// preventing another holder from releasing a lock it does not own.
var releaseScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("del", KEYS[1])
end
return 0
`)

// refreshScript atomically extends the TTL only when the stored token matches.
var refreshScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("pexpire", KEYS[1], ARGV[2])
end
return 0
`)
