package inspection

import (
	"context"
	"time"

	"github.com/gin-gonic/gin"
)

// contextWithTimeout 从请求上下文派生超时上下文
func contextWithTimeout(c *gin.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(c.Request.Context(), d)
}
