package middleware

import (
	"context"
	"net/http"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/gin-gonic/gin"
)

// UploadRateSource reads recent aggregate ingress bandwidth in decimal Mbps.
// A successful Rates includes idle users with zero; ActiveRates omits idle users.
type UploadRateSource interface {
	Rates(ctx context.Context, userIDs []int64) (map[int64]float64, error)
	ActiveRates(ctx context.Context) (map[int64]float64, error)
}

const uploadRateSourceKey = "realtimeUploadRateSource"

func UploadRateContext(source UploadRateSource) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.Method == http.MethodGet && source != nil {
			c.Set(uploadRateSourceKey, source)
		}
		c.Next()
	}
}

func UploadRateSourceFromContext(c *gin.Context) UploadRateSource {
	value, _ := c.Get(uploadRateSourceKey)
	source, _ := value.(UploadRateSource)
	return source
}

// ReadUserUploadRates handles the shared failure contract of the two
// explicitly scoped queries. Unknown samples must never be reported as zero.
func ReadUserUploadRates(c *gin.Context, userIDs []int64) (map[int64]float64, bool) {
	if source := UploadRateSourceFromContext(c); source != nil {
		rates, err := source.Rates(c.Request.Context(), userIDs)
		if err == nil {
			return rates, true
		}
	}
	UploadRatesUnavailable(c)
	return nil, false
}

func UploadRatesUnavailable(c *gin.Context) {
	response.Error(c, http.StatusServiceUnavailable, "Realtime upload rates unavailable")
}
