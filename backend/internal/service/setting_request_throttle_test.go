//go:build unit

package service

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type requestThrottleTestRepo struct {
	*settingRepoStub
	writeErr error
}

func (r *requestThrottleTestRepo) SetMultiple(_ context.Context, values map[string]string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.writeErr != nil {
		return r.writeErr
	}
	for key, value := range values {
		r.values[key] = value
	}
	return nil
}

func TestRequestThrottleSettingsAcrossReplicas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		repo := &requestThrottleTestRepo{settingRepoStub: &settingRepoStub{values: map[string]string{}}}
		writer := NewSettingService(repo, &config.Config{})
		replica := NewSettingService(repo, &config.Config{})

		require.False(t, writer.IsRequestThrottleEnabled(ctx), "missing setting on upgrade")
		require.NoError(t, writer.InitializeDefaultSettings(ctx))
		require.Equal(t, "false", repo.values[SettingKeyRequestThrottleEnabled])
		require.Equal(t, "always", repo.values[SettingKeyUploadRateDisplayMode])
		require.False(t, replica.IsRequestThrottleEnabled(ctx))

		update := func(value string) error {
			return writer.persistSystemSettingsUpdates(ctx, map[string]string{SettingKeyRequestThrottleEnabled: value})
		}
		require.NoError(t, update("true"))
		require.True(t, writer.IsRequestThrottleEnabled(ctx))
		time.Sleep(requestThrottleSettingTTL)
		require.True(t, replica.IsRequestThrottleEnabled(ctx))

		repo.writeErr = errors.New("write failed")
		require.ErrorIs(t, update("false"), repo.writeErr)
		require.True(t, writer.IsRequestThrottleEnabled(ctx))
		repo.err = errors.New("read failed")
		time.Sleep(requestThrottleSettingTTL)
		require.True(t, replica.IsRequestThrottleEnabled(ctx), "a failed refresh preserves the last setting")
		repo.writeErr, repo.err = nil, nil
		require.NoError(t, update("false"))
		require.False(t, writer.IsRequestThrottleEnabled(ctx))
		time.Sleep(requestThrottleSettingTTL)
		require.False(t, replica.IsRequestThrottleEnabled(ctx))
	})
}

func TestRequestThrottleSettingsConcurrentReadersShareOneRefresh(t *testing.T) {
	repo := &settingRepoStub{values: map[string]string{SettingKeyRequestThrottleEnabled: "true"}}
	svc := NewSettingService(repo, &config.Config{})
	start := make(chan struct{})
	results := make(chan bool, 32)
	for range cap(results) {
		go func() {
			<-start
			results <- svc.IsRequestThrottleEnabled(t.Context())
		}()
	}
	close(start)
	for range cap(results) {
		require.True(t, <-results)
	}
	require.Equal(t, 1, repo.getValueCalls)
}
