package handler

import (
	"context"
	"io"
	"strings"
	"time"

	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/kouleen/gateway/internal/sse"
)

// sseHeartbeat 心跳间隔，用于及时发现断开的客户端并保持代理连接存活
const sseHeartbeat = 20 * time.Second

// SSEHandler 建立 SSE 长连接。
// 浏览器 EventSource 无法自定义请求头，因此鉴权中间件允许 SSE 路径从 query 读取 token。
func SSEHandler(ctx context.Context, c *app.RequestContext) {
	userID, _ := metainfo.GetPersistentValue(ctx, "x-user-id")
	if userID == "" {
		c.JSON(consts.StatusUnauthorized, map[string]interface{}{
			"code":    consts.StatusUnauthorized,
			"message": "Unauthorized",
		})
		return
	}

	sub := sse.DefaultHub.Subscribe(userID)

	pr, pw := io.Pipe()
	c.SetStatusCode(consts.StatusOK)
	c.Header("Content-Type", "text/event-stream; charset=utf-8")
	c.Header("Cache-Control", "no-cache")
	c.Header("X-Accel-Buffering", "no")
	c.SetBodyStream(pr, -1)

	// 响应体由 Hertz 在 handler 返回后读取，因此连接的注销必须放在写协程退出时
	go func() {
		defer func() {
			sse.DefaultHub.Unsubscribe(sub)
			_ = pw.Close()
		}()

		// 首帧立即下发，促使 Hertz 写出响应头；retry 控制浏览器重连间隔
		if _, err := io.WriteString(pw, ": connected\nretry: 3000\n\n"); err != nil {
			return
		}

		ticker := time.NewTicker(sseHeartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-sub.Done:
				return
			case ev := <-sub.Events:
				if err := writeSSEEvent(pw, ev); err != nil {
					return
				}
			case <-ticker.C:
				// 必须用命名事件而非 SSE 注释，前端 EventSource 才能观察到心跳
				if _, err := io.WriteString(pw, "event: ping\ndata: 0\n\n"); err != nil {
					return
				}
			}
		}
	}()
}

// writeSSEEvent 按 SSE 规范写出一条事件，data 按行拆分。
func writeSSEEvent(w io.Writer, ev sse.Event) error {
	name := ev.Name
	if name == "" {
		name = "message"
	}
	var b strings.Builder
	b.WriteString("event: ")
	b.WriteString(name)
	b.WriteString("\n")
	for _, line := range strings.Split(string(ev.Data), "\n") {
		b.WriteString("data: ")
		b.WriteString(line)
		b.WriteString("\n")
	}
	b.WriteString("\n")
	_, err := io.WriteString(w, b.String())
	return err
}
