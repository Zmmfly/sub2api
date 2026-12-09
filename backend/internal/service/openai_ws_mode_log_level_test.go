package service

import (
	"context"
	"errors"
	"testing"

	coderws "github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

// WS mode lines embed upstream codes, messages and causes. Their level comes
// from the helper, never from keywords such as "error" inside those values.
func TestOpenAIWSModeLogHelpersUseExplicitLevels(t *testing.T) {
	sink, restore := captureStructuredLog(t)
	defer restore()

	logOpenAIWSModeInfo("ingress_ws_turn_chain account_id=%d cause=%s", 7, "upstream error: request failed")
	logOpenAIWSModeWarn("ingress_ws_error_event account_id=%d code=%s message=%s", 7, "invalid_request_error", "Store must be set to false")

	require.True(t, sink.ContainsMessageAtLevel("ingress_ws_turn_chain", "info"))
	require.False(t, sink.ContainsMessageAtLevel("ingress_ws_turn_chain", "error"))
	require.True(t, sink.ContainsMessageAtLevel("ingress_ws_error_event", "warn"))
	require.False(t, sink.ContainsMessageAtLevel("ingress_ws_error_event", "error"))
}

// isOpenAIWSIngressIdleClose matches only the exact gateway idle close, not a
// joined or wrapped error carrying another failure.
func TestIsOpenAIWSIngressIdleCloseMatchesExactIdleCloseOnly(t *testing.T) {
	idle := NewOpenAIWSClientCloseError(coderws.StatusNormalClosure, "websocket idle timeout", context.DeadlineExceeded)
	require.True(t, isOpenAIWSIngressIdleClose(idle))
	require.False(t, isOpenAIWSIngressIdleClose(errors.Join(idle, ErrOpenAIWSIngressLeaseLost)))
	require.False(t, isOpenAIWSIngressIdleClose(NewOpenAIWSClientCloseError(coderws.StatusPolicyViolation, "timeout", context.DeadlineExceeded)))
}
