// Reference wiring for explicit /v1/responses/compact timeout & redirect safety.
// 1. 在 backend/internal/service/openai_http_phase_guard.go 中：
//    - 新增 finishOpenAICompactTimeoutError(c)
//    - 在 handleOpenAIHTTPPhaseError() 的 response_header_timeout 自动切号条件中增加：
//        !isExplicitOpenAICompactContext(c)
// 2. 在 backend/internal/repository/http_upstream.go 的 CheckRedirect 中：
//    - 当 service.HTTPUpstreamRedirectsDisabled(req.Context()) 为 true 时返回 http.ErrUseLastResponse，
//      防止显式 /v1/responses/compact 跟随上游 3xx 重定向导致重复执行或丢失响应边界。

package service

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

func finishOpenAICompactTimeoutError(c *gin.Context) {
	if c == nil {
		return
	}
	StopOpenAICompactSSEKeepaliveCommitted(c)
	const timeoutMsg = "OpenAI upstream produced no output before the deadline"
	if c.Writer != nil && c.Writer.Written() {
		MarkOpsStreamFailure(c, "first_output_timeout", "first_output_timeout", timeoutMsg, http.StatusGatewayTimeout)
	}
	if !IsResponseCommitted(c) {
		if c.Writer != nil && c.Writer.Written() {
			if strings.Contains(c.Writer.Header().Get("Content-Type"), "text/event-stream") {
				writeOpenAICompactSSEFailureMessage(c, http.StatusGatewayTimeout, "first_output_timeout", timeoutMsg)
			}
		} else {
			c.JSON(http.StatusGatewayTimeout, gin.H{"error": gin.H{"type": "first_output_timeout", "message": timeoutMsg}})
		}
		MarkResponseCommitted(c)
	}
}
