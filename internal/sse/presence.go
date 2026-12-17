package sse

import (
	"context"
	"log"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/kouleen/gateway/internal/middleware"
)

const (
	// PresenceKey 全局在线用户 ZSET：member=userId，score=最近一次心跳的毫秒时间戳。
	// 多副本共用同一个 key，ZADD 同 member 只更新分数，天然按用户去重。
	PresenceKey = "sse:online:users"
	// presenceWindow 在线判定窗口：心跳间隔 20s，取 90s 容忍连续丢失。
	presenceWindow = 90 * time.Second
)

// TouchPresence 批量续期一批用户的活跃时间。
func TouchPresence(ctx context.Context, userIDs []string) error {
	rdb := middleware.GetRedisClient()
	if rdb == nil || len(userIDs) == 0 {
		return nil
	}
	now := float64(time.Now().UnixMilli())
	members := make([]redis.Z, 0, len(userIDs))
	for _, id := range userIDs {
		if id == "" {
			continue
		}
		members = append(members, redis.Z{Score: now, Member: id})
	}
	if len(members) == 0 {
		return nil
	}
	return rdb.ZAdd(ctx, PresenceKey, members...).Err()
}

// TouchPresenceNow 用独立短超时上下文续期单个用户，避免请求上下文随 handler 返回被取消。
func TouchPresenceNow(userID string) {
	if userID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := TouchPresence(ctx, []string{userID}); err != nil {
		log.Printf("sse presence touch failed, user=%s: %v", userID, err)
	}
}

// OnlineUserIDs 返回窗口内仍有心跳的在线用户 ID（去重后的全局名单）。
func OnlineUserIDs(ctx context.Context) ([]string, error) {
	rdb := middleware.GetRedisClient()
	if rdb == nil {
		return nil, middleware.ErrRedisNotInitialized
	}
	minPresenceWindow := strconv.FormatInt(time.Now().Add(-presenceWindow).UnixMilli(), 10)
	return rdb.ZRangeByScore(ctx, PresenceKey, &redis.ZRangeBy{
		Min: minPresenceWindow,
		Max: "+inf",
	}).Result()
}

// CleanPresence 清理窗口外的过期成员，避免 ZSET 无限增长。
func CleanPresence(ctx context.Context) error {
	rdb := middleware.GetRedisClient()
	if rdb == nil {
		return nil
	}
	maxPresenceWindow := strconv.FormatInt(time.Now().Add(-presenceWindow).UnixMilli(), 10)
	return rdb.ZRemRangeByScore(ctx, PresenceKey, "-inf", maxPresenceWindow).Err()
}

// LocalUserIDs 返回当前实例持有的在线用户 ID（去重）。
func (h *Hub) LocalUserIDs() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ids := make([]string, 0, len(h.byUser))
	for id := range h.byUser {
		ids = append(ids, id)
	}
	return ids
}
