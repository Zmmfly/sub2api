package service

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type openAIWSClientReaderKey struct{}

// A coder/websocket read cannot be cancelled without closing the socket.
// Hand the one outstanding read from the active response to the next turn
// (or account retry). A pipelined create stays in this single slot.
type openAIWSClientReader struct {
	conn         *coderws.Conn
	traffic      *OpenAIWSClientTraffic
	pending      chan openAIWSClientReadResult
	completed    string
	routeHistory *openAIWSRouteHistory
}

func withOpenAIWSClientReader(ctx context.Context, c *gin.Context, conn *coderws.Conn) context.Context {
	const key = "openai.ws.client_reader"
	val, _ := c.Get(key)
	reader, _ := val.(*openAIWSClientReader)
	if reader == nil || reader.conn != conn {
		reader = &openAIWSClientReader{conn: conn, traffic: OpenAIWSClientTrafficFromContext(ctx)}
		c.Set(key, reader)
	}
	return context.WithValue(ctx, openAIWSClientReaderKey{}, reader)
}

func openAIWSClientReaderFrom(ctx context.Context) *openAIWSClientReader {
	reader, _ := ctx.Value(openAIWSClientReaderKey{}).(*openAIWSClientReader)
	return reader
}

func (r *openAIWSClientReader) peek() chan openAIWSClientReadResult {
	if r.pending == nil {
		result := make(chan openAIWSClientReadResult, 1)
		r.pending = result
		r.traffic.beforeRead()
		go func() {
			kind, payload, err := r.conn.Read(context.Background())
			r.traffic.afterRead(len(payload), err)
			result <- openAIWSClientReadResult{kind, payload, err}
		}()
	}
	return r.pending
}

func openAIWSInterruptID(frame []byte) (string, bool) {
	if gjson.GetBytes(frame, "type").String() != "response.interrupt" || !gjson.ValidBytes(frame) {
		return "", false
	}
	return gjson.GetBytes(frame, "response_id").String(), true
}

func (r *openAIWSClientReader) replyIdleInterrupt(ctx context.Context, id string, timeout time.Duration) error {
	kind := "response.interrupt.failed"
	if id != "" && id == r.completed {
		// The requested response already has its terminal event on this socket.
		kind = "response.interrupt.accepted"
	}
	frame, _ := json.Marshal(map[string]string{"type": kind, "response_id": id})
	writeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return r.traffic.WriteClientMessage(writeCtx, r.conn, coderws.MessageText, frame)
}

// Only the response whose ID the client actually saw may be interrupted.
type openAIWSInterruptTurn struct {
	clientID, upstreamID string
	stop, done           chan struct{}
	forwarded, acked     bool
}

func (t *openAIWSInterruptTurn) start(ctx context.Context, lease *openAIWSConnLease, clientID, upstreamID string, timeout time.Duration) {
	r := openAIWSClientReaderFrom(ctx)
	if r == nil || t.done != nil || clientID == "" || upstreamID == "" {
		return
	}
	t.clientID, t.upstreamID = clientID, upstreamID
	t.stop, t.done = make(chan struct{}), make(chan struct{})
	r.traffic.markTurnReadEnd()
	go func() {
		defer close(t.done)
		for {
			next := r.peek()
			select {
			case <-t.stop:
				return
			case msg := <-next:
				id, interrupt := openAIWSInterruptID(msg.payload)
				if msg.err != nil || !interrupt {
					next <- msg
					return
				}
				r.pending = nil
				r.traffic.markTurnReadEnd()
				if id != clientID {
					if r.replyIdleInterrupt(ctx, id, timeout) != nil {
						return
					}
					continue
				}
				// Construct the control message from its protocol fields. It
				// cannot be interpreted upstream as an unadmitted create.
				control := map[string]string{"type": "response.interrupt", "response_id": upstreamID}
				if mode := gjson.GetBytes(msg.payload, "mode"); mode.Exists() {
					control["mode"] = mode.String()
				}
				if err := lease.WriteJSONWithContextTimeout(ctx, control, timeout); err != nil {
					lease.MarkBroken()
				} else {
					t.forwarded = true
				}
				return
			}
		}
	}()
}

func (t *openAIWSInterruptTurn) join() {
	if t.stop != nil {
		close(t.stop)
		<-t.done
		t.stop = nil
	}
}

func (t *openAIWSInterruptTurn) acknowledgement(kind string, frame []byte) ([]byte, bool) {
	if kind != "response.interrupt.accepted" && kind != "response.interrupt.failed" {
		return nil, false
	}
	if t.upstreamID == "" || gjson.GetBytes(frame, "response_id").String() != t.upstreamID {
		return nil, true
	}
	t.acked = true
	if t.clientID != t.upstreamID {
		frame, _ = sjson.SetBytes(frame, "response_id", t.clientID)
	}
	return frame, true
}

// Codex accepts the acknowledgement on either side of the terminal event.
// Consume both before releasing a pooled socket to another turn or client.
func (t *openAIWSInterruptTurn) finish(ctx context.Context, lease *openAIWSConnLease, timeout time.Duration, write func([]byte) error) {
	t.join()
	if !t.forwarded || t.acked {
		return
	}
	// Generation is over. An upstream missing the control acknowledgement
	// must not hold the account slot for the full generation read timeout.
	readCtx, cancel := context.WithTimeout(ctx, min(timeout, 5*time.Second))
	defer cancel()
	for {
		frame, err := lease.ReadMessageContext(readCtx)
		if err == nil {
			kind := gjson.GetBytes(frame, "type").String()
			if kind == openai.CodexRateLimitsEventType {
				continue
			}
			if ack, _ := t.acknowledgement(kind, frame); ack != nil {
				_ = write(ack)
				return
			}
		}
		lease.MarkBroken()
		frame, _ = json.Marshal(map[string]string{"type": "response.interrupt.failed", "response_id": t.clientID})
		_ = write(frame)
		return
	}
}
