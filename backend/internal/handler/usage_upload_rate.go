package handler

import (
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
)

func (h *UsageHandler) DashboardUploadRate(c *gin.Context) {
	subject, ok := middleware.GetAuthSubjectFromContext(c)
	if !ok || subject.UserID <= 0 {
		response.Unauthorized(c, "User not authenticated")
		return
	}
	rates, ok := middleware.ReadUserUploadRates(c, []int64{subject.UserID})
	if ok {
		response.Success(c, gin.H{"upload_mbps": rates[subject.UserID]})
	}
}
