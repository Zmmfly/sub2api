//go:build unit

package service

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestAdminUploadLimitsInvalidateEveryKey(t *testing.T) {
	ctx := context.Background()
	users := &userRepoStub{user: &User{ID: 40, Status: StatusActive, RequestUploadMbps: 3, UserUploadMbps: 9}}
	keys := []string{"first", "second"}
	var lookups int
	credentials := &authRepoStub{
		listKeysByUserID: func(_ context.Context, userID int64) ([]string, error) {
			require.Equal(t, users.user.ID, userID)
			return keys, nil
		},
		getByKeyForAuth: func(_ context.Context, credential string) (*APIKey, error) {
			lookups++
			u := *users.user
			return &APIKey{ID: 15, Key: credential, UserID: u.ID, User: &u, Status: StatusActive}, nil
		},
	}
	api := NewAPIKeyService(credentials, nil, nil, nil, nil, nil, &config.Config{
		APIKeyAuth: config.APIKeyAuthCacheConfig{L1Size: 1000, L1TTLSeconds: 60},
	})
	require.NotNil(t, api.authCacheL1)
	t.Cleanup(api.authCacheL1.Close)
	admin := &adminServiceImpl{userRepo: users, authCacheInvalidator: api}

	checkKeys := func(request, global, wantLookups int) {
		t.Helper()
		for _, key := range keys {
			got, err := api.GetByKey(ctx, key)
			require.NoError(t, err)
			require.Equal(t, request, got.User.RequestUploadMbps)
			require.Equal(t, global, got.User.UserUploadMbps)
		}
		api.authCacheL1.Wait()
		require.Equal(t, wantLookups, lookups)
	}

	checkKeys(3, 9, 2)
	checkKeys(3, 9, 2)
	_, err := admin.UpdateUser(ctx, users.user.ID, &UpdateUserInput{RequestUploadMbps: pointerToInt(7)})
	require.NoError(t, err)
	checkKeys(7, 9, 4)
	_, err = admin.UpdateUser(ctx, users.user.ID, &UpdateUserInput{UserUploadMbps: pointerToInt(19)})
	require.NoError(t, err)
	checkKeys(7, 19, 6)
}

func TestAPIKeyUploadLimitsRefreshPreThrottleSnapshot(t *testing.T) {
	ctx := context.Background()
	key := &APIKey{ID: 1, UserID: 4, Status: StatusActive, Key: "existing-key",
		User: &User{ID: 4, Status: StatusActive, RequestUploadMbps: 6, UserUploadMbps: 23}}
	var lookups int
	keys := &authRepoStub{getByKeyForAuth: func(context.Context, string) (*APIKey, error) {
		lookups++
		return key, nil
	}}
	var cached APIKeyAuthCacheEntry
	require.NoError(t, json.Unmarshal([]byte(`{"snapshot":{"version":29,"api_key_id":1,"user_id":4,"status":"active","user":{"id":4,"status":"active"}}}`), &cached))
	cache := &authCacheStub{getAuthCache: func(context.Context, string) (*APIKeyAuthCacheEntry, error) { return &cached, nil }}
	api := NewAPIKeyService(keys, nil, nil, nil, nil, cache, &config.Config{
		APIKeyAuth: config.APIKeyAuthCacheConfig{L2TTLSeconds: 60},
	})
	checkRates := func() {
		t.Helper()
		got, err := api.GetByKey(ctx, key.Key)
		require.NoError(t, err)
		require.Equal(t, 6, got.User.RequestUploadMbps)
		require.Equal(t, 23, got.User.UserUploadMbps)
		require.Equal(t, 1, lookups)
	}
	checkRates()
	require.Equal(t, []string{api.authCacheKey(key.Key)}, cache.setAuthKeys)
	encoded, err := json.Marshal(&APIKeyAuthCacheEntry{Snapshot: api.snapshotFromAPIKey(ctx, key)})
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(encoded, &cached))
	checkRates()
}
