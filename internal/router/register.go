package router

import (
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/kouleen/gateway/internal/handler"
)

// RegisterRoutes 注册所有路由
func RegisterRoutes(h *server.Hertz) {
	apiGroup := h.Group("/api")
	{
		apiGroup.GET("/address/get", handler.GetAddress)
		// SSE 长连接（事件由 Redis 频道推送）
		apiGroup.GET("/sse/subscribe", handler.SSEHandler)
		// 在线用户名单（读 Redis presence ZSET）
		apiGroup.GET("/sse/online", handler.OnlineUsersHandler)
		// Webhook入口
		apiGroup.GET("/webhook/update", handler.WebhookUpdate)

		// 直调模式（调试用）
		//apiGroup.POST("/:service/:method", handler.DirectCallHandler)

		// 自定义路由通配入口（所有自定义路径走这里）
		apiGroup.Any("/*path", handler.CustomRouteHandler)
	}
}
