package service

import (
	"context"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

func TestOpenAIWSInterruptIDParsing(t *testing.T) {
	id, ok := openAIWSInterruptID([]byte(`{"type":"response.interrupt","response_id":"resp_123"}`))
	require.True(t, ok)
	require.Equal(t, "resp_123", id)

	id, ok = openAIWSInterruptID([]byte(`{"type":"response.interrupt"}`))
	require.True(t, ok)
	require.Equal(t, "", id)

	_, ok = openAIWSInterruptID([]byte(`{"type":"response.create","model":"gpt-5.4"}`))
	require.False(t, ok)

	_, ok = openAIWSInterruptID([]byte(`{"type":"response.interrupt"`))
	require.False(t, ok)
}

func TestOpenAIWSIdleInterruptBetweenTurnsDoesNotCloseSocket(t *testing.T) {
	upstream := newWSTrafficUpstream(t, coderws.CompressionDisabled, func(frame []byte, index int) ([][]byte, bool) {
		switch index {
		case 0:
			return wsTrafficCompletedTurn(t, "resp_turn_1", "first"), false
		default:
			return wsTrafficCompletedTurn(t, "resp_turn_2", "second"), false
		}
	})
	svc, account := newWSTrafficGatewayService(t, upstream)
	ingress := startWSClientTrafficIngress(t, svc, account)
	client := dialWSClientTraffic(t, ingress, coderws.CompressionDisabled)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Complete turn 1.
	require.Equal(t, "response.completed", client.turn(t, `{"type":"response.create","model":"gpt-5.1","input":"hi"}`).terminal)

	// Interrupting the already-completed response replies accepted without closing the socket.
	require.NoError(t, client.conn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.interrupt","response_id":"resp_turn_1"}`)))
	_, frame, err := client.conn.Read(ctx)
	require.NoError(t, err)
	require.JSONEq(t, `{"type":"response.interrupt.accepted","response_id":"resp_turn_1"}`, string(frame))

	// Interrupting an unknown response ID while idle replies failed without closing the socket.
	require.NoError(t, client.conn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.interrupt","response_id":"resp_unknown"}`)))
	_, frame, err = client.conn.Read(ctx)
	require.NoError(t, err)
	require.JSONEq(t, `{"type":"response.interrupt.failed","response_id":"resp_unknown"}`, string(frame))

	// Subsequent turn still succeeds on the same WebSocket connection.
	turn2 := client.turn(t, `{"type":"response.create","model":"gpt-5.1","input":"next"}`)
	require.Equal(t, "response.completed", turn2.terminal)

	require.NoError(t, client.conn.Close(coderws.StatusNormalClosure, ""))
	require.NoError(t, ingress.waitDone(t))
	require.Equal(t, 2, ingress.turnCount())
}
