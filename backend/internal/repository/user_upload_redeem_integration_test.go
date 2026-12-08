//go:build integration

package repository

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/pagination"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestUserUploadMigrationBackfillsExistingUsers(t *testing.T) {
	ctx := t.Context()
	tx := testTx(t)
	// Exercise the shipped migration against existing rows, independently of
	// the current ent defaults and the real users table.
	_, err := tx.ExecContext(ctx, "CREATE TEMP TABLE users (id bigint PRIMARY KEY)")
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "INSERT INTO users (id) VALUES (1), (2)")
	require.NoError(t, err)
	migration, err := migrations.FS.ReadFile("263_user_request_throttle.sql")
	require.NoError(t, err)
	for range 2 {
		_, err = tx.ExecContext(ctx, string(migration))
		require.NoError(t, err)
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO users (id) VALUES (3)")
	require.NoError(t, err)
	var count int
	err = tx.QueryRowContext(ctx, "SELECT count(*) FROM users WHERE request_upload_mbps = 2 AND user_upload_mbps = 2").Scan(&count)
	require.NoError(t, err)
	require.Equal(t, 3, count)
}

func TestUserUploadRatesAndRedemption(t *testing.T) {
	ctx := t.Context()
	client := testEntClient(t)
	users := NewUserRepository(client, integrationDB)
	keyRepo := NewAPIKeyRepository(client, integrationDB)
	codes := NewRedeemCodeRepository(client)
	cfg := &config.Config{APIKeyAuth: config.APIKeyAuthCacheConfig{L2TTLSeconds: 600}}
	authCache := NewAPIKeyCache(testRedis(t))
	auth := service.NewAPIKeyService(keyRepo, users, nil, nil, nil, authCache, cfg)
	admin := service.NewAdminService(cfg, users, nil, nil, nil, keyRepo, codes, nil, nil, nil, nil, nil, auth, client, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	// Leave the optional Redis redeem lock out of this fixture so simultaneous
	// claimants exercise the database's one-use predicate and atomic addition.
	redeem := service.NewRedeemService(codes, users, nil, nil, nil, client, auth, nil)

	newUser := func(label string) *service.User {
		t.Helper()
		u := &service.User{Email: label + "@example.com", PasswordHash: "test-hash", Role: service.RoleUser, Status: service.StatusActive, Concurrency: 5}
		require.NoError(t, users.Create(ctx, u))
		t.Cleanup(func() {
			_, err := integrationDB.ExecContext(context.Background(), "DELETE FROM users WHERE id = $1", u.ID)
			require.NoError(t, err)
		})
		return u
	}
	alice, bob := newUser("upload-alice"), newUser("upload-bob")
	newKey := func(userID int64, index int) string {
		t.Helper()
		key := mustCreateApiKey(t, client, &service.APIKey{UserID: userID, Key: fmt.Sprintf("sk-upload-%d-%d", userID, index)})
		t.Cleanup(func() {
			_, err := integrationDB.ExecContext(context.Background(), "DELETE FROM api_keys WHERE id = $1", key.ID)
			require.NoError(t, err)
		})
		return key.Key
	}
	aliceKeys := []string{newKey(alice.ID, 1), newKey(alice.ID, 2)}
	bobKey := newKey(bob.ID, 1)
	requireRates := func(t *testing.T, id int64, request, global int) {
		t.Helper()
		u, err := users.GetByID(ctx, id)
		require.NoError(t, err)
		require.Equal(t, request, u.RequestUploadMbps)
		require.Equal(t, global, u.UserUploadMbps)
	}
	requireAuthRates := func(t *testing.T, credential string, id int64, request, global int) {
		t.Helper()
		key, err := auth.GetByKey(ctx, credential)
		require.NoError(t, err)
		require.Equal(t, id, key.User.ID)
		require.Equal(t, request, key.User.RequestUploadMbps)
		require.Equal(t, global, key.User.UserUploadMbps)
		cacheKey := fmt.Sprintf("%x", sha256.Sum256([]byte(credential)))
		cached, err := authCache.GetAuthCache(ctx, cacheKey)
		require.NoError(t, err)
		require.Equal(t, request, cached.Snapshot.User.RequestUploadMbps)
		require.Equal(t, global, cached.Snapshot.User.UserUploadMbps)
	}
	requireEvicted := func(t *testing.T, credential string) {
		t.Helper()
		cacheKey := fmt.Sprintf("%x", sha256.Sum256([]byte(credential)))
		_, err := authCache.GetAuthCache(ctx, cacheKey)
		require.ErrorIs(t, err, redis.Nil)
	}
	generate := func(t *testing.T, kind string, value float64, count int) []service.RedeemCode {
		t.Helper()
		batch, err := admin.GenerateRedeemCodes(ctx, &service.GenerateRedeemCodesInput{Type: kind, Value: value, Count: count})
		require.NoError(t, err)
		require.Len(t, batch, count)
		for _, code := range batch {
			t.Cleanup(func() {
				require.NoError(t, codes.Delete(context.Background(), code.ID))
			})
		}
		return batch
	}

	t.Run("independent single and batch changes invalidate every affected key", func(t *testing.T) {
		outside := newUser("upload-other")
		for _, u := range []*service.User{alice, bob, outside} {
			require.Equal(t, 2, u.RequestUploadMbps)
			require.Equal(t, 2, u.UserUploadMbps)
			requireRates(t, u.ID, 2, 2)
		}
		for _, key := range aliceKeys {
			requireAuthRates(t, key, alice.ID, 2, 2)
		}
		requireAuthRates(t, bobKey, bob.ID, 2, 2)
		request := 7
		affected, err := admin.BatchUpdateLimits(ctx, []int64{alice.ID, bob.ID}, service.UserLimitUpdates{RequestUploadMbps: &request})
		require.NoError(t, err)
		require.Equal(t, 2, affected)
		for _, key := range aliceKeys {
			requireEvicted(t, key)
			requireAuthRates(t, key, alice.ID, 7, 2)
		}
		requireEvicted(t, bobKey)
		requireAuthRates(t, bobKey, bob.ID, 7, 2)

		global := 13
		_, err = admin.UpdateUser(ctx, alice.ID, &service.UpdateUserInput{UserUploadMbps: &global})
		require.NoError(t, err)
		for _, key := range aliceKeys {
			requireEvicted(t, key)
			requireAuthRates(t, key, alice.ID, 7, 13)
		}
		requireAuthRates(t, bobKey, bob.ID, 7, 2)

		global = 10
		affected, err = admin.BatchUpdateLimits(ctx, []int64{alice.ID, bob.ID}, service.UserLimitUpdates{UserUploadMbps: &global})
		require.NoError(t, err)
		require.Equal(t, 2, affected)
		requireRates(t, outside.ID, 2, 2)
		requireRates(t, alice.ID, 7, 10)
		requireRates(t, bob.ID, 7, 10)
		stale, err := users.GetByID(ctx, bob.ID)
		require.NoError(t, err)
		request = 6
		_, err = admin.UpdateUser(ctx, bob.ID, &service.UpdateUserInput{RequestUploadMbps: &request})
		require.NoError(t, err)
		stale.Notes = "profile edit from stale snapshot"
		require.NoError(t, users.Update(ctx, stale, service.UserUpdateFields{Notes: true}))
		requireRates(t, bob.ID, 6, 10)
	})

	t.Run("each code adds only its named rate and records the recipient", func(t *testing.T) {
		request, global := 7, 10
		_, err := admin.BatchUpdateLimits(ctx, []int64{alice.ID, bob.ID}, service.UserLimitUpdates{RequestUploadMbps: &request, UserUploadMbps: &global})
		require.NoError(t, err)
		for _, tc := range []struct {
			kind            string
			value           float64
			request, global int
		}{
			{service.RedeemTypeRequestUpload, 3, 10, 10},
			{service.RedeemTypeUserUpload, 5, 10, 15},
		} {
			u, err := users.GetByID(ctx, alice.ID)
			require.NoError(t, err)
			for _, key := range aliceKeys {
				requireAuthRates(t, key, alice.ID, u.RequestUploadMbps, u.UserUploadMbps)
			}
			code := generate(t, tc.kind, tc.value, 1)[0]
			got, err := redeem.Redeem(ctx, alice.ID, code.Code)
			require.NoError(t, err)
			require.Equal(t, tc.kind, got.Type)
			require.Equal(t, tc.value, got.Value)
			require.Equal(t, service.StatusUsed, got.Status)
			require.Equal(t, &alice.ID, got.UsedBy)
			require.NotNil(t, got.UsedAt)
			_, err = redeem.Redeem(ctx, bob.ID, code.Code)
			require.ErrorIs(t, err, service.ErrRedeemCodeUsed)
			requireRates(t, alice.ID, tc.request, tc.global)
			requireRates(t, bob.ID, 7, 10)
			for _, key := range aliceKeys {
				requireEvicted(t, key)
				requireAuthRates(t, key, alice.ID, tc.request, tc.global)
			}
			history, _, err := codes.ListByUserPaginated(ctx, alice.ID, pagination.PaginationParams{Page: 1, PageSize: 10}, tc.kind)
			require.NoError(t, err)
			require.Len(t, history, 1)
			require.Equal(t, code.ID, history[0].ID)
		}
	})

	t.Run("concurrent single use and increments", func(t *testing.T) {
		target := newUser("upload-racing")
		const count = 6
		batch := generate(t, service.RedeemTypeUserUpload, 2, count)
		shared := generate(t, service.RedeemTypeRequestUpload, 4, 1)[0]
		start := make(chan struct{})
		var unique, duplicate []<-chan error
		run := func(code string) <-chan error {
			done := make(chan error, 1)
			go func() {
				<-start
				_, err := redeem.Redeem(ctx, target.ID, code)
				done <- err
			}()
			return done
		}
		for _, code := range batch {
			unique = append(unique, run(code.Code))
			duplicate = append(duplicate, run(shared.Code))
		}
		close(start)
		for _, result := range unique {
			require.NoError(t, <-result)
		}
		claims := 0
		for _, result := range duplicate {
			if err := <-result; err == nil {
				claims++
			} else {
				require.ErrorIs(t, err, service.ErrRedeemCodeUsed)
			}
		}
		require.Equal(t, 1, claims)
		requireRates(t, target.ID, 2+4, 2+2*count)
	})

	t.Run("overflow rolls back mark-used and can be retried", func(t *testing.T) {
		outside := newUser("upload-overflow")
		for _, kind := range []string{service.RedeemTypeRequestUpload, service.RedeemTypeUserUpload} {
			limit := math.MaxInt32
			limits := service.UserLimitUpdates{RequestUploadMbps: &limit}
			if kind == service.RedeemTypeUserUpload {
				limits = service.UserLimitUpdates{UserUploadMbps: &limit}
			}
			_, err := admin.BatchUpdateLimits(ctx, []int64{outside.ID}, limits)
			require.NoError(t, err)
			code := generate(t, kind, 1, 1)[0]
			_, err = redeem.Redeem(ctx, outside.ID, code.Code)
			require.ErrorIs(t, err, service.ErrUploadRateOverflow)
			unused, err := codes.GetByID(ctx, code.ID)
			require.NoError(t, err)
			require.Equal(t, service.StatusUnused, unused.Status)
			require.Nil(t, unused.UsedBy)
			require.Nil(t, unused.UsedAt)
			if kind == service.RedeemTypeRequestUpload {
				requireRates(t, outside.ID, limit, 2)
			} else {
				requireRates(t, outside.ID, 3, limit)
			}
			limit = 2
			_, err = admin.BatchUpdateLimits(ctx, []int64{outside.ID}, limits)
			require.NoError(t, err)
			_, err = redeem.Redeem(ctx, outside.ID, code.Code)
			require.NoError(t, err)
		}
		requireRates(t, outside.ID, 3, 3)
	})
}
