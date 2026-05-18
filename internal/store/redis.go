package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	lockPrefix   = "idem:lock:"
	respPrefix   = "idem:resp:"
	fpPrefix     = "idem:fp:"
	notifyPrefix = "idem:notify:"

	pollInterval = 500 * time.Millisecond
)

// acquireScript atomically checks the cached response, detects fingerprint conflicts,
// and attempts to acquire the distributed lock in a single round-trip.
//
// KEYS[1] = idem:lock:{key}
// KEYS[2] = idem:resp:{key}
// KEYS[3] = idem:fp:{key}
// ARGV[1] = jobID, ARGV[2] = fingerprint, ARGV[3] = lockTTL (s), ARGV[4] = keyTTL (s)
//
// Returns: {"hit"|"conflict"|"acquired"|"inflight", data}
var acquireScript = redis.NewScript(`
local lockKey = KEYS[1]
local respKey = KEYS[2]
local fpKey   = KEYS[3]
local jobID   = ARGV[1]
local fp      = ARGV[2]
local lockTTL = tonumber(ARGV[3])
local keyTTL  = tonumber(ARGV[4])

local cached = redis.call('GET', respKey)
if cached ~= false then
    return {'hit', cached}
end

local storedFP = redis.call('GET', fpKey)
if storedFP ~= false and storedFP ~= fp then
    return {'conflict', ''}
end

local locked = redis.call('SET', lockKey, jobID, 'NX', 'EX', lockTTL)
if locked then
    redis.call('SET', fpKey, fp, 'EX', keyTTL)
    return {'acquired', ''}
end

return {'inflight', ''}
`)

type redisPayload struct {
	Fingerprint string              `json:"fingerprint"`
	Status      int                 `json:"status"`
	Headers     map[string][]string `json:"headers"`
	Body        []byte              `json:"body"`
}

type RedisStore struct {
	client  redis.UniversalClient
	lockTTL time.Duration
	keyTTL  time.Duration
}

func NewRedisStore(url string, lockTTL, keyTTL time.Duration) (*RedisStore, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	return &RedisStore{
		client:  redis.NewClient(opts),
		lockTTL: lockTTL,
		keyTTL:  keyTTL,
	}, nil
}

func (r *RedisStore) Acquire(ctx context.Context, req AcquireRequest) (AcquireResult, error) {
	keys := []string{
		lockPrefix + req.Key,
		respPrefix + req.Key,
		fpPrefix + req.Key,
	}
	val, err := acquireScript.Run(ctx, r.client, keys,
		uuid.New().String(),
		req.Fingerprint,
		int(r.lockTTL.Seconds()),
		int(r.keyTTL.Seconds()),
	).Result()
	if err != nil {
		return AcquireResult{}, fmt.Errorf("acquire script: %w", err)
	}

	arr, ok := val.([]interface{})
	if !ok || len(arr) < 2 {
		return AcquireResult{}, fmt.Errorf("unexpected acquire result shape: %T", val)
	}
	op, _ := arr[0].(string)
	data, _ := arr[1].(string)

	switch op {
	case "hit":
		stored, err := decodePayload(data)
		if err != nil {
			return AcquireResult{}, err
		}
		if stored.Fingerprint != req.Fingerprint {
			return AcquireResult{Conflict: true}, nil
		}
		return AcquireResult{Acquired: true, Stored: &StoredResponse{
			Fingerprint: stored.Fingerprint,
			Status:      stored.Status,
			Headers:     stored.Headers,
			Body:        stored.Body,
		}}, nil
	case "conflict":
		return AcquireResult{Conflict: true}, nil
	case "acquired":
		return AcquireResult{Acquired: true}, nil
	case "inflight":
		return AcquireResult{InFlight: true}, nil
	default:
		return AcquireResult{}, fmt.Errorf("unknown acquire op: %q", op)
	}
}

func (r *RedisStore) StoreResponse(ctx context.Context, key string, resp StoredResponse) error {
	data, err := json.Marshal(redisPayload{
		Fingerprint: resp.Fingerprint,
		Status:      resp.Status,
		Headers:     resp.Headers,
		Body:        resp.Body,
	})
	if err != nil {
		return fmt.Errorf("marshal response: %w", err)
	}

	pipe := r.client.Pipeline()
	pipe.Set(ctx, respPrefix+key, data, r.keyTTL)
	pipe.Publish(ctx, notifyPrefix+key, "done")
	pipe.Del(ctx, lockPrefix+key)
	_, err = pipe.Exec(ctx)
	return err
}

func (r *RedisStore) WaitForResponse(ctx context.Context, key string) (*StoredResponse, error) {
	sub := r.client.Subscribe(ctx, notifyPrefix+key)
	defer sub.Close()

	// Obtain the message channel BEFORE the initial GET so any publish that
	// fires between Subscribe and getCached lands in the buffer and is not lost.
	msgCh := sub.Channel()

	// Fast path: primary may have already finished before we subscribed.
	if resp, err := r.getCached(ctx, key); err == nil && resp != nil {
		return resp, nil
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-msgCh:
			return r.getCached(ctx, key)
		case <-ticker.C:
			if resp, err := r.getCached(ctx, key); err == nil && resp != nil {
				return resp, nil
			}
		}
	}
}

func (r *RedisStore) Release(ctx context.Context, key string) error {
	return r.client.Del(ctx, lockPrefix+key).Err()
}

func (r *RedisStore) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

func (r *RedisStore) getCached(ctx context.Context, key string) (*StoredResponse, error) {
	data, err := r.client.Get(ctx, respPrefix+key).Bytes()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	p, err := decodePayload(string(data))
	if err != nil {
		return nil, err
	}
	return &StoredResponse{
		Fingerprint: p.Fingerprint,
		Status:      p.Status,
		Headers:     p.Headers,
		Body:        p.Body,
	}, nil
}

func decodePayload(data string) (*redisPayload, error) {
	var p redisPayload
	if err := json.Unmarshal([]byte(data), &p); err != nil {
		return nil, fmt.Errorf("decode redis payload: %w", err)
	}
	return &p, nil
}
