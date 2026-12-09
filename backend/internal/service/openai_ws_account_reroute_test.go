package service

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestOpenAIWSBeforeTurnBusyRerouteUsesPortableFullInput(t *testing.T) {
	history := &openAIWSRouteHistory{}
	history.begin([]byte(`{"type":"response.create","model":"gpt-5.1","input":"question"}`))
	history.observe([]byte(`{"type":"response.completed","response":{"id":"resp_old_account","output":[{"type":"message","id":"msg_old_account","role":"assistant","content":"answer"}]}}`))
	current := []byte(`{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_old_account","input":[{"role":"user","content":"next"}]}`)
	history.begin(current)
	hooks := &OpenAIWSIngressHooks{BeforeTurn: func(turn int) error {
		require.Equal(t, 2, turn)
		return &OpenAIWSAccountBusyError{AccountID: 71}
	}}

	err := hooks.beforeTurn(2, current, "gpt-5.1", history)
	var next *OpenAIWSModelReroute
	require.ErrorAs(t, err, &next)
	require.Equal(t, int64(71), next.ExcludedAccountID)
	require.Equal(t, "gpt-5.1", next.Model)
	require.Empty(t, gjson.GetBytes(next.Payload, "previous_response_id").String())
	require.NotContains(t, string(next.Payload), "resp_old_account")
	require.Len(t, gjson.GetBytes(next.Payload, "input").Array(), 3)
	require.Equal(t, "next", gjson.GetBytes(next.Payload, "input.2.content").String())
}

func TestOpenAIWSBeforeTurnBusyRerouteRejectsIncompleteContinuation(t *testing.T) {
	history := &openAIWSRouteHistory{}
	history.begin([]byte(`{"type":"response.create","model":"gpt-5.1","input":"question"}`))
	current := []byte(`{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_not_observed","input":"next"}`)
	history.begin(current)
	hooks := &OpenAIWSIngressHooks{BeforeTurn: func(int) error {
		return &OpenAIWSAccountBusyError{AccountID: 71}
	}}

	err := hooks.beforeTurn(2, current, "gpt-5.1", history)
	require.True(t, isOpenAIWSRerouteInputError(err))
	require.False(t, errors.Is(err, ErrOpenAIWSReselectAccount))
	var next *OpenAIWSModelReroute
	require.False(t, errors.As(err, &next))

	retry, retryErr := prepareOpenAIWSModelReroute([]byte(`{"type":"response.create","model":"gpt-5.1","input":"full portable input"}`), "gpt-5.1", history)
	require.NoError(t, retryErr)
	require.Empty(t, gjson.GetBytes(retry.Payload, "previous_response_id").String())
}
