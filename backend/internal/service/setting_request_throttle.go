package service

import (
	"context"
	"errors"
	"time"
)

const requestThrottleSettingTTL = 5 * time.Second

type UploadRateDisplayMode string

const (
	UploadRateDisplayAlways        UploadRateDisplayMode = "always"
	UploadRateDisplayWhenThrottled UploadRateDisplayMode = "when_throttled"
	UploadRateDisplayHidden        UploadRateDisplayMode = "hidden"
)

func (m UploadRateDisplayMode) IsValid() bool {
	return m == UploadRateDisplayAlways || m == UploadRateDisplayWhenThrottled || m == UploadRateDisplayHidden
}

func parseUploadRateDisplayMode(raw string) UploadRateDisplayMode {
	if mode := UploadRateDisplayMode(raw); mode.IsValid() {
		return mode
	}
	return UploadRateDisplayAlways
}

type requestThrottleSetting struct {
	enabled bool
	expires time.Time
}

func (s *SettingService) IsRequestThrottleEnabled(ctx context.Context) bool {
	if s == nil || s.settingRepo == nil {
		return false
	}
	if setting := s.requestThrottleCache.Load(); setting != nil && time.Now().Before(setting.expires) {
		return setting.enabled
	}

	s.requestThrottleMu.Lock()
	defer s.requestThrottleMu.Unlock()
	last := s.requestThrottleCache.Load()
	if last != nil && time.Now().Before(last.expires) {
		return last.enabled
	}

	dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), gatewayForwardingDBTimeout)
	defer cancel()
	raw, err := s.settingRepo.GetValue(dbCtx, SettingKeyRequestThrottleEnabled)
	enabled := raw == "true"
	if err != nil && !errors.Is(err, ErrSettingNotFound) && last != nil {
		enabled = last.enabled
	}
	s.cacheRequestThrottleEnabled(enabled)
	return enabled
}

func (s *SettingService) persistSystemSettingsUpdates(ctx context.Context, updates map[string]string) error {
	throttle, hasThrottle := updates[SettingKeyRequestThrottleEnabled]
	if !hasThrottle {
		return s.settingRepo.SetMultiple(ctx, updates)
	}

	// Serialize storage and cache publication with request-side refreshes.
	s.requestThrottleMu.Lock()
	defer s.requestThrottleMu.Unlock()
	if err := s.settingRepo.SetMultiple(ctx, updates); err != nil {
		return err
	}
	s.cacheRequestThrottleEnabled(throttle == "true")
	return nil
}

// The caller holds requestThrottleMu through the storage operation and cache publication.
func (s *SettingService) cacheRequestThrottleEnabled(enabled bool) {
	s.requestThrottleCache.Store(&requestThrottleSetting{enabled: enabled, expires: time.Now().Add(requestThrottleSettingTTL)})
}
