package admin

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestRequestThrottleAdminSettingRoundTrip(t *testing.T) {
	h, repo := newStepUpSwitchTestHandler(t, nil)
	const throttleKey = service.SettingKeyRequestThrottleEnabled
	const modeKey = service.SettingKeyUploadRateDisplayMode
	check := func(rec *httptest.ResponseRecorder, enabled bool, mode string) {
		t.Helper()
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var response struct {
			Data map[string]any `json:"data"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
		require.Equal(t, enabled, response.Data[throttleKey])
		require.Equal(t, mode, response.Data[modeKey])
		require.Equal(t, enabled, h.settingService.IsRequestThrottleEnabled(t.Context()))
	}
	get := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodGet, "/api/v1/admin/settings", nil)
		h.GetSettings(c)
		return rec
	}

	check(get(), false, "always")
	check(doUpdateSettings(t, h, map[string]any{throttleKey: true}, nil), true, "always")
	require.Equal(t, "true", repo.lastUpdates[throttleKey])
	require.NotContains(t, repo.lastUpdates, modeKey)
	for _, mode := range []string{"when_throttled", "always", "hidden"} {
		check(doUpdateSettings(t, h, map[string]any{modeKey: mode}, nil), true, mode)
		require.Equal(t, mode, repo.lastUpdates[modeKey])
		require.NotContains(t, repo.lastUpdates, throttleKey)
		check(get(), true, mode)
	}
	check(doUpdateSettings(t, h, map[string]any{"site_name": "legacy panel", modeKey: nil}, nil), true, "hidden")
	require.NotContains(t, repo.lastUpdates, throttleKey)
	require.NotContains(t, repo.lastUpdates, modeKey)
	for _, invalid := range []any{"", "other", true} {
		rec := doUpdateSettings(t, h, map[string]any{modeKey: invalid, throttleKey: false}, nil)
		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		check(get(), true, "hidden")
	}
	check(doUpdateSettings(t, h, map[string]any{throttleKey: false}, nil), false, "hidden")
	require.Equal(t, "false", repo.lastUpdates[throttleKey])
}

func TestUploadRateDisplayOnlyAudit(t *testing.T) {
	before := &service.SystemSettings{RequestThrottleEnabled: true, UploadRateDisplayMode: service.UploadRateDisplayAlways}
	after := &service.SystemSettings{RequestThrottleEnabled: true, UploadRateDisplayMode: service.UploadRateDisplayHidden}
	changed := diffSettings(before, after, nil, nil, UpdateSettingsRequest{})
	require.Contains(t, changed, service.SettingKeyUploadRateDisplayMode)
	require.NotContains(t, changed, service.SettingKeyRequestThrottleEnabled)
}
