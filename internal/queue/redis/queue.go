package redisqueue

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type Message struct {
	ID         string
	EndpointID string
}

type Queue struct {
	client    *redis.Client
	stream    string
	group     string
	retryZSet string
}

var (
	popDueRetriesLua = redis.NewScript(`
		local items = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
		if #items > 0 then
			redis.call('ZREM', KEYS[1], unpack(items))
		end
		return items
	`)

	renewLockLua = redis.NewScript(`
		if redis.call('GET', KEYS[1]) == ARGV[1] then
			return redis.call('PEXPIRE', KEYS[1], ARGV[2])
		end
		return 0
	`)

	releaseLockLua = redis.NewScript(`
		if redis.call('GET', KEYS[1]) == ARGV[1] then
			return redis.call('DEL', KEYS[1])
		end
		return 0
	`)
)

func New(ctx context.Context, addr, password string, db int, stream, group, retryZSet string) (*Queue, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})

	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}

	q := &Queue{
		client:    client,
		stream:    stream,
		group:     group,
		retryZSet: retryZSet,
	}
	if err := q.EnsureGroup(ctx); err != nil {
		_ = client.Close()
		return nil, err
	}
	return q, nil
}

func (q *Queue) Close() error {
	return q.client.Close()
}

func (q *Queue) Ping(ctx context.Context) error {
	return q.client.Ping(ctx).Err()
}

func (q *Queue) Client() *redis.Client {
	return q.client
}

func (q *Queue) EnsureGroup(ctx context.Context) error {
	err := q.client.XGroupCreateMkStream(ctx, q.stream, q.group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("create redis consumer group: %w", err)
	}
	return nil
}

func (q *Queue) EnqueueEndpoint(ctx context.Context, endpointID string) error {
	return q.client.XAdd(ctx, &redis.XAddArgs{
		Stream: q.stream,
		MaxLen: 100000,
		Approx: true,
		Values: map[string]any{
			"endpoint_id": endpointID,
		},
	}).Err()
}

func (q *Queue) EnqueueEndpoints(ctx context.Context, endpointIDs []string) error {
	if len(endpointIDs) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(endpointIDs))
	pipe := q.client.Pipeline()
	for _, id := range endpointIDs {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: q.stream,
			MaxLen: 100000,
			Approx: true,
			Values: map[string]any{
				"endpoint_id": id,
			},
		})
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (q *Queue) ReadBatch(ctx context.Context, consumer string, count int64, block time.Duration) ([]Message, error) {
	res, err := q.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    q.group,
		Consumer: consumer,
		Streams:  []string{q.stream, ">"},
		Count:    count,
		Block:    block,
	}).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		if strings.Contains(err.Error(), "NOGROUP") {
			if gErr := q.EnsureGroup(ctx); gErr == nil {
				return nil, nil
			}
		}
		return nil, err
	}

	var msgs []Message
	for _, s := range res {
		for _, xm := range s.Messages {
			epID, _ := xm.Values["endpoint_id"].(string)
			if epID != "" {
				msgs = append(msgs, Message{ID: xm.ID, EndpointID: epID})
			}
		}
	}
	return msgs, nil
}

func (q *Queue) AckMessage(ctx context.Context, msgID string) error {
	return q.client.XAck(ctx, q.stream, q.group, msgID).Err()
}

func (q *Queue) AutoClaim(ctx context.Context, consumer string, minIdle time.Duration, count int64) ([]Message, error) {
	xmsgs, _, err := q.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   q.stream,
		Group:    q.group,
		Consumer: consumer,
		MinIdle:  minIdle,
		Start:    "0-0",
		Count:    count,
	}).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		if strings.Contains(err.Error(), "NOGROUP") {
			if gErr := q.EnsureGroup(ctx); gErr == nil {
				return nil, nil
			}
		}
		return nil, err
	}

	var msgs []Message
	for _, xm := range xmsgs {
		epID, _ := xm.Values["endpoint_id"].(string)
		if epID != "" {
			msgs = append(msgs, Message{ID: xm.ID, EndpointID: epID})
		}
	}
	return msgs, nil
}

func (q *Queue) ScheduleRetry(ctx context.Context, endpointID string, readyAt time.Time) error {
	return q.client.ZAdd(ctx, q.retryZSet, redis.Z{
		Score:  float64(readyAt.UnixMilli()),
		Member: endpointID,
	}).Err()
}

func (q *Queue) PopDueRetries(ctx context.Context, now time.Time, limit int) ([]string, error) {
	res, err := popDueRetriesLua.Run(ctx, q.client, []string{q.retryZSet}, strconv.FormatInt(now.UnixMilli(), 10), limit).StringSlice()
	if err == redis.Nil {
		return nil, nil
	}
	return res, err
}

func lockKey(endpointID string) string {
	return "lock:endpoint:" + endpointID
}

func (q *Queue) AcquireEndpointLock(ctx context.Context, endpointID, workerID string, ttl time.Duration) (bool, error) {
	return q.client.SetNX(ctx, lockKey(endpointID), workerID, ttl).Result()
}

func (q *Queue) RenewEndpointLock(ctx context.Context, endpointID, workerID string, ttl time.Duration) (bool, error) {
	res, err := renewLockLua.Run(ctx, q.client, []string{lockKey(endpointID)}, workerID, ttl.Milliseconds()).Int()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}

func (q *Queue) ReleaseEndpointLock(ctx context.Context, endpointID, workerID string) error {
	_, err := releaseLockLua.Run(ctx, q.client, []string{lockKey(endpointID)}, workerID).Result()
	return err
}
