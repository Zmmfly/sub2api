package admin

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
)

const maxUploadRateUsers = 500

func (h *UserHandler) GetUploadRates(c *gin.Context) {
	raw := c.Query("user_ids")
	if raw == "" || strings.Count(raw, ",") >= maxUploadRateUsers {
		response.BadRequest(c, "user_ids must contain between 1 and 500 user IDs")
		return
	}
	var userIDs []int64
	for token := range strings.SplitSeq(raw, ",") {
		id, err := strconv.ParseInt(strings.TrimSpace(token), 10, 64)
		if err != nil || id <= 0 {
			response.BadRequest(c, "Invalid user_id")
			return
		}
		userIDs = append(userIDs, id)
	}
	rates, ok := middleware.ReadUserUploadRates(c, userIDs)
	if ok {
		response.Success(c, gin.H{"upload_mbps_by_user": rates})
	}
}

func (h *OpsHandler) GetUserUploadRates(c *gin.Context) {
	if h.opsService == nil {
		response.Error(c, http.StatusServiceUnavailable, "Ops service not available")
		return
	}
	ctx := c.Request.Context()
	if err := h.opsService.RequireMonitoringEnabled(ctx); err != nil {
		response.ErrorFrom(c, err)
		return
	}
	if !h.opsService.IsRealtimeMonitoringEnabled(ctx) {
		response.Success(c, gin.H{"enabled": false, "upload_mbps_by_user": gin.H{}})
		return
	}
	if source := middleware.UploadRateSourceFromContext(c); source != nil {
		rates, err := source.ActiveRates(ctx)
		if err == nil {
			response.Success(c, gin.H{"enabled": true, "upload_mbps_by_user": rates})
			return
		}
	}
	middleware.UploadRatesUnavailable(c)
}
