package handler

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/kouleen/gateway/internal/config"
	"github.com/kouleen/gateway/internal/idlmanager"
	"github.com/kouleen/gateway/internal/middleware"
	"golang.org/x/crypto/bcrypt"
)

// WebhookUpdate IDL仓库更新Webhook（兼容GitHub）
func WebhookUpdate(ctx context.Context, c *app.RequestContext) {
	secret := config.GlobalConfig.WebhookSecret
	if secret != "" {
		// 校验签名
		sign, ok := c.GetQuery("secret")
		if !ok {
			c.JSON(consts.StatusForbidden, map[string]string{"message": "secret not found"})
			return
		}
		if err := bcrypt.CompareHashAndPassword([]byte(secret), []byte(sign)); err != nil {
			c.JSON(consts.StatusForbidden, map[string]string{"message": "secret incorrect"})
			return
		}
	}

	// 异步执行更新，不阻塞Webhook请求
	go func() {
		// 1. 本实例先更新，确保收到Webhook的副本不依赖消息投递
		if err := idlmanager.GetManager().TriggerUpdate(); err != nil {
			log.Printf("IDL update failed: %v", err)
			return
		}
		// 2. 发布事件通知其他副本；用Background而非请求ctx，响应返回后ctx可能已取消
		payload, err := json.Marshal(middleware.UpdateEvent{
			InstanceID:  idlmanager.InstanceID(),
			TriggeredAt: time.Now().Unix(),
		})
		if err != nil {
			log.Printf("marshal IDL update event failed: %v", err)
			return
		}
		if err := middleware.Publish(context.Background(), config.GlobalConfig.IDLUpdateChannel, payload); err != nil {
			log.Printf("publish IDL update event failed: %v", err)
		}
	}()

	c.JSON(consts.StatusOK, map[string]string{"message": "update triggered"})
}
