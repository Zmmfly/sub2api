package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const openAIWSQuotaSnapshotTestEvent = `{"type":"codex.rate_limits","id":"evt_quota","rate_limits":{"primary":{"used_percent":67},"secondary":{"used_percent":32}}}`

func newOpenAIWSQuotaTestUpstream(t *testing.T) *wsTrafficUpstream {
	t.Helper()
	return newWSTrafficUpstream(t, coderws.CompressionDisabled, func(_ []byte, _ int) ([][]byte, bool) {
		turn := wsTrafficCompletedTurn(t, "resp_quota_test", "hello")
		return [][]byte{
			[]byte(openAIWSQuotaSnapshotTestEvent),
			turn[0],
			[]byte(`{"type":"codex.response.metadata","response_id":"resp_quota_test","metadata":{}}`),
			turn[1],
			[]byte(openAIWSQuotaSnapshotTestEvent),
			turn[2],
		}, false
	})
}

func TestOpenAIWSQuotaSnapshotIsNotRelayedByCtxPool(t *testing.T) {
	upstream := newOpenAIWSQuotaTestUpstream(t)
	svc, account := newWSTrafficGatewayService(t, upstream)
	ingress := startWSClientTrafficIngress(t, svc, account)
	client := dialWSClientTraffic(t, ingress, coderws.CompressionDisabled)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, client.conn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","input":"hi"}`)))

	for _, want := range []string{"response.created", "codex.response.metadata", "response.output_text.delta", "response.completed"} {
		_, message, err := client.conn.Read(ctx)
		require.NoError(t, err)
		require.Equal(t, want, gjson.GetBytes(message, "type").String(), string(message))
		if want == "response.completed" {
			require.EqualValues(t, 3, gjson.GetBytes(message, "response.usage.input_tokens").Int())
			require.EqualValues(t, 2, gjson.GetBytes(message, "response.usage.output_tokens").Int())
		}
	}
	require.NoError(t, client.conn.Close(coderws.StatusNormalClosure, ""))
	require.NoError(t, ingress.waitDone(t))
}

func TestOpenAIWSQuotaSnapshotBeforeReadFailureDoesNotPermitReplay(t *testing.T) {
	upstream := newWSTrafficUpstream(t, coderws.CompressionDisabled, func(_ []byte, _ int) ([][]byte, bool) {
		return [][]byte{[]byte(openAIWSQuotaSnapshotTestEvent)}, true
	})
	svc, account := newWSTrafficGatewayService(t, upstream)
	ingress := startWSClientTrafficIngress(t, svc, account)
	client := dialWSClientTraffic(t, ingress, coderws.CompressionDisabled)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, client.conn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","input":"hi"}`)))

	_, message, err := client.conn.Read(ctx)
	require.Error(t, err)
	require.Empty(t, message)
	require.Error(t, ingress.waitDone(t))
	require.Equal(t, 1, upstream.mark().received, "an ambiguous disconnect after upstream frames must not replay the turn")
}

func TestOpenAIWSQuotaSnapshotIsNotRelayedToSSE(t *testing.T) {
	upstream := newOpenAIWSQuotaTestUpstream(t)
	svc, account := newWSTrafficGatewayService(t, upstream)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	result, err := svc.Forward(ctx, c, account, []byte(`{"model":"gpt-5.1","stream":true,"input":"hi"}`))
	require.NoError(t, err)
	require.True(t, result.OpenAIWSMode)
	require.Equal(t, "resp_quota_test", result.RequestID)
	require.EqualValues(t, 3, result.Usage.InputTokens)
	require.EqualValues(t, 2, result.Usage.OutputTokens)

	body := recorder.Body.String()
	require.NotContains(t, body, "codex.rate_limits")
	require.NotContains(t, body, "used_percent")
	var events []string
	for line := range strings.SplitSeq(body, "\n") {
		if data, ok := extractOpenAISSEDataLine(line); ok {
			events = append(events, gjson.Get(data, "type").String())
		}
	}
	require.Equal(t, []string{"response.created", "codex.response.metadata", "response.output_text.delta", "response.completed"}, events)
}
