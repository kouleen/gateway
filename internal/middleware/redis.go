package middleware

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrRedisNotInitialized Redis客户端未初始化时返回，避免nil调用
var ErrRedisNotInitialized = errors.New("redis client not initialized")

// UpdateEvent IDL热更新事件（发布订阅消息体）
type UpdateEvent struct {
	InstanceID  string `json:"instance_id"`  // 发布方实例ID，订阅方据此跳过自己发的消息
	TriggeredAt int64  `json:"triggered_at"` // 发布时间戳（秒）
}

var redisClient *redis.Client

// InitRedis 初始化Redis连接（全局单例）
func InitRedis(addr, password string, db int) {
	redisClient = redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
		PoolSize:     10,
	})

	if err := redisClient.Ping(context.Background()).Err(); err != nil {
		log.Fatalf("connect redis failed: %v", err)
	}
	log.Println("redis initialized successfully")
}

// GetRedisClient 返回全局 Redis 客户端，未初始化时返回 nil。
// 供 SSE presence 等需要直接操作 Redis 数据结构的模块使用。
func GetRedisClient() *redis.Client {
	return redisClient
}

// GetUserIdByToken 根据Token查询用户ID
// Key约定：auth:token:{token}  value: 用户ID
func GetUserIdByToken(ctx context.Context, token string) (string, error) {
	return redisClient.Get(ctx, token).Result()
}

// Publish 向指定频道发布消息；redis未初始化时返回ErrRedisNotInitialized
func Publish(ctx context.Context, channel string, payload []byte) error {
	if redisClient == nil {
		return ErrRedisNotInitialized
	}
	return redisClient.Publish(ctx, channel, payload).Err()
}

// Subscribe 订阅频道并等待订阅确认，返回PubSub由调用方管理生命周期；
// go-redis内部自动处理断线重连，ctx取消或调用Close后Channel()才会关闭
func Subscribe(ctx context.Context, channels ...string) (*redis.PubSub, error) {
	if redisClient == nil {
		return nil, ErrRedisNotInitialized
	}
	pubSub := redisClient.Subscribe(ctx, channels...)
	// 阻塞等待订阅确认，启动期立即暴露连接/权限问题
	if _, err := pubSub.Receive(ctx); err != nil {
		_ = pubSub.Close()
		return nil, err
	}
	return pubSub, nil
}
