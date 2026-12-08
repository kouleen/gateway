package handler

import (
	"context"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/google/uuid"
)

func GetAddress(ctx context.Context, c *app.RequestContext) {
	newUUID, _ := uuid.NewUUID()
	clientIP := c.ClientIP()
	c.JSON(consts.StatusOK, map[string]interface{}{
		"sign":    time.Now().UnixMilli(),
		"code":    consts.StatusOK,
		"data":    clientIP,
		"message": consts.StatusMessage(consts.StatusOK),
		"traceId": newUUID.String(),
	})
	return
}
