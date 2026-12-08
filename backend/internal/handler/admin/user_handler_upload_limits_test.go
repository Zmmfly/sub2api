package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type adminUploadUserRepo struct {
	service.UserRepository
	user   service.User
	fields service.UserUpdateFields
}

func (r *adminUploadUserRepo) Create(_ context.Context, u *service.User) error {
	u.ID = 42
	r.user = *u
	return nil
}

func (r *adminUploadUserRepo) GetByID(_ context.Context, id int64) (*service.User, error) {
	if r.user.ID != id {
		return nil, service.ErrUserNotFound
	}
	u := r.user
	return &u, nil
}

func (r *adminUploadUserRepo) Update(_ context.Context, u *service.User, fields service.UserUpdateFields) error {
	r.user = *u
	r.fields = fields
	return nil
}

// Exercise JSON binding, the admin service's partial-update mask and the
// complete admin DTO with both asymmetric limits and the create defaults.
func TestAdminUserUploadLimitsCreateAndEdit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	users := &adminUploadUserRepo{}
	admin := service.NewAdminService(nil, users, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	h := NewUserHandler(admin, nil, nil, nil, nil, nil, nil)
	router := gin.New()
	const path = "/api/v1/admin/users"
	router.POST(path, h.Create)
	router.PUT(path+"/:id", h.Update)

	for _, tc := range []struct {
		method, url     string
		data            map[string]any
		request, global int
		fields          service.UserUpdateFields
	}{
		{http.MethodPost, path, map[string]any{"email": "default@example.com", "password": "pass123"}, 2, 2, service.UserUpdateFields{}},
		{http.MethodPost, path, map[string]any{"email": "explicit@example.com", "password": "pass123", "request_upload_mbps": 4, "user_upload_mbps": 11}, 4, 11, service.UserUpdateFields{}},
		{http.MethodPut, path + "/42", map[string]any{"request_upload_mbps": 7}, 7, 11, service.UserUpdateFields{RequestUploadMbps: true}},
		{http.MethodPut, path + "/42", map[string]any{"user_upload_mbps": 23}, 7, 23, service.UserUpdateFields{UserUploadMbps: true}},
		{http.MethodPut, path + "/42", map[string]any{"username": "renamed"}, 7, 23, service.UserUpdateFields{Username: true}},
	} {
		result := doJSON(t, router, tc.method, tc.url, tc.data)
		require.Equal(t, http.StatusOK, result.Code, result.Body.String())
		var envelope struct {
			Data struct {
				Request int `json:"request_upload_mbps"`
				User    int `json:"user_upload_mbps"`
			}
		}
		require.NoError(t, json.Unmarshal(result.Body.Bytes(), &envelope))
		require.Equal(t, tc.request, envelope.Data.Request)
		require.Equal(t, tc.global, envelope.Data.User)
		require.Equal(t, tc.request, users.user.RequestUploadMbps)
		require.Equal(t, tc.global, users.user.UserUploadMbps)
		require.Equal(t, tc.fields, users.fields)
	}
	for _, value := range []any{0, -1, 1.5, int64(2147483648)} {
		for _, field := range []string{"request_upload_mbps", "user_upload_mbps"} {
			data := map[string]any{"email": "invalid@example.com", "password": "pass123", field: value}
			require.Equal(t, http.StatusBadRequest, doJSON(t, router, http.MethodPost, path, data).Code)
			require.Equal(t, http.StatusBadRequest, doJSON(t, router, http.MethodPut, path+"/42", map[string]any{field: value}).Code)
		}
	}
	require.Equal(t, 7, users.user.RequestUploadMbps)
	require.Equal(t, 23, users.user.UserUploadMbps)
}
