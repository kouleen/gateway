package sse

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/kouleen/gateway/internal/middleware"
)

const (
	// subscriberBuffer 单个连接的待发送事件缓冲，超过说明客户端消费过慢
	subscriberBuffer = 64
	// presenceTouchInterval 在线状态续期间隔，与 handler 的心跳间隔保持一致
	presenceTouchInterval = 20 * time.Second
)

// PushMessage 是发布到 Redis 频道的推送消息体。
// UserID 为空表示广播给本实例所有在线连接。
type PushMessage struct {
	UserID string          `json:"userId"`
	Event  string          `json:"event"`
	Data   json.RawMessage `json:"data"`
}

// Event 是一条待下发的 SSE 事件。
type Event struct {
	Name string
	Data []byte
}

// Subscriber 代表一条 SSE 连接。
type Subscriber struct {
	UserID string
	Events chan Event
	Done   chan struct{}
	once   sync.Once
}

func (s *Subscriber) close() {
	s.once.Do(func() {
		close(s.Done)
	})
}

func (s *Subscriber) push(ev Event) {
	select {
	case s.Events <- ev:
	default:
		// 客户端消费过慢：主动断开让其重连，避免阻塞整个广播
		log.Printf("sse subscriber slow, user=%s, close connection", s.UserID)
		s.close()
	}
}

// Hub 维护当前网关实例上的 SSE 连接，并把 Redis 消息扇出到本地连接。
type Hub struct {
	mu     sync.RWMutex
	subs   map[*Subscriber]struct{}
	byUser map[string]map[*Subscriber]struct{}
}

// NewHub 创建连接池。
func NewHub() *Hub {
	return &Hub{
		subs:   make(map[*Subscriber]struct{}),
		byUser: make(map[string]map[*Subscriber]struct{}),
	}
}

// DefaultHub 进程内默认 Hub。
var DefaultHub = NewHub()

// Subscribe 注册一条连接。
func (h *Hub) Subscribe(userID string) *Subscriber {
	s := &Subscriber{
		UserID: userID,
		Events: make(chan Event, subscriberBuffer),
		Done:   make(chan struct{}),
	}
	h.mu.Lock()
	h.subs[s] = struct{}{}
	if h.byUser[userID] == nil {
		h.byUser[userID] = make(map[*Subscriber]struct{})
	}
	h.byUser[userID][s] = struct{}{}
	h.mu.Unlock()
	return s
}

// Unsubscribe 移除连接，重复调用安全。
func (h *Hub) Unsubscribe(s *Subscriber) {
	h.mu.Lock()
	if _, ok := h.subs[s]; ok {
		delete(h.subs, s)
		delete(h.byUser[s.UserID], s)
		if len(h.byUser[s.UserID]) == 0 {
			delete(h.byUser, s.UserID)
		}
	}
	h.mu.Unlock()
	s.close()
}

// Broadcast 按 UserID 定向推送，UserID 为空时广播。
func (h *Hub) Broadcast(msg PushMessage) {
	ev := Event{Name: msg.Event, Data: compactData(msg.Data)}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if msg.UserID == "" {
		for s := range h.subs {
			s.push(ev)
		}
		return
	}
	for s := range h.byUser[msg.UserID] {
		s.push(ev)
	}
}

// compactData 保证 data 是单行 JSON，避免多行内容破坏 SSE 帧格式。
func compactData(raw json.RawMessage) []byte {
	if len(raw) == 0 || !json.Valid(raw) {
		return []byte("{}")
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return []byte("{}")
	}
	return buf.Bytes()
}

// Consume 订阅 Redis 频道并持续扇出；返回即代表订阅中断。
func (h *Hub) Consume(ctx context.Context, channel string) error {
	pubsub, err := middleware.Subscribe(ctx, channel)
	if err != nil {
		return err
	}
	defer func() {
		_ = pubsub.Close()
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-pubsub.Channel():
			if !ok {
				return nil
			}
			var push PushMessage
			if err := json.Unmarshal([]byte(msg.Payload), &push); err != nil {
				log.Printf("sse invalid message on channel %s: %v", channel, err)
				continue
			}
			h.Broadcast(push)
		}
	}
}

// Start 后台消费 Redis 频道，异常退出后每 5 秒重试；同时启动在线状态续期。
func Start(ctx context.Context, channel string) {
	go func() {
		for {
			err := DefaultHub.Consume(ctx, channel)
			if ctx.Err() != nil {
				return
			}
			log.Printf("sse consume channel %s stopped: %v, retry in 5s", channel, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
			}
		}
	}()
	startPresenceLoop(ctx)
}

// startPresenceLoop 每 20s 批量续期本实例所有在线用户，每 60s 清理一次过期成员。
// 不在断开时 ZREM：同一用户可能在其他副本/标签页仍有连接，交给时间窗口自然过期。
func startPresenceLoop(ctx context.Context) {
	go func() {
		touchTicker := time.NewTicker(presenceTouchInterval)
		defer touchTicker.Stop()
		cleanTicker := time.NewTicker(60 * time.Second)
		defer cleanTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-touchTicker.C:
				ids := DefaultHub.LocalUserIDs()
				if len(ids) == 0 {
					continue
				}
				touchCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				if err := TouchPresence(touchCtx, ids); err != nil {
					log.Printf("sse presence touch failed: %v", err)
				}
				cancel()
			case <-cleanTicker.C:
				cleanCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				if err := CleanPresence(cleanCtx); err != nil {
					log.Printf("sse presence clean failed: %v", err)
				}
				cancel()
			}
		}
	}()
}
