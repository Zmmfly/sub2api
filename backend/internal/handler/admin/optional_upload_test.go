package admin

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"testing/iotest"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/pkg/uploadrate"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestOptionalAdminUploadFailureStopsMutation(t *testing.T) {
	for _, tc := range []struct {
		path    string
		handler gin.HandlerFunc
		cause   error
		status  int
	}{
		{"/backups", (&BackupHandler{}).CreateBackup, os.ErrDeadlineExceeded, http.StatusRequestTimeout},
		{"/accounts/refresh-tier", (&AccountHandler{}).BatchRefreshTier, uploadrate.ErrUnavailable, http.StatusServiceUnavailable},
	} {
		t.Run(tc.path, func(t *testing.T) {
			router := gin.New()
			router.POST(tc.path, func(c *gin.Context) {
				response.RecordRequestBodyReadError(c, tc.cause)
				c.Next()
			}, tc.handler)
			req := httptest.NewRequest(http.MethodPost, tc.path, io.NopCloser(iotest.ErrReader(tc.cause)))
			rec := httptest.NewRecorder()
			// Reaching the operation would panic because its service is unset.
			router.ServeHTTP(rec, req)
			require.Equal(t, tc.status, rec.Code)
		})
	}
}
