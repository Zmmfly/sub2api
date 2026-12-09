package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/uploadrate"
	coderws "github.com/coder/websocket"
)

type openAIWSClientReadResult struct {
	messageType coderws.MessageType
	payload     []byte
	err         error
}

// ReadOpenAIWSClientMessage keeps one reader alive while control events send
// their close frame, then closes the transport and joins that reader.
func ReadOpenAIWSClientMessage(
	controlCtx context.Context,
	conn *coderws.Conn,
	timeout time.Duration,
	timeoutStatus coderws.StatusCode,
	timeoutReason string,
) (coderws.MessageType, []byte, error) {
	return readOpenAIWSClientMessageMetered(
		controlCtx,
		conn,
		timeout,
		timeoutStatus,
		timeoutReason,
		nil,
		nil,
		nil,
	)
}

// readOpenAIWSClientMessageMetered supports readers whose timeout starts after
// a state transition, such as a completed passthrough turn. When timeoutActive
// is nil, a positive timeout starts immediately. A non-nil meter attributes the
// read to the client connection's turns.
func readOpenAIWSClientMessageMetered(
	controlCtx context.Context,
	conn *coderws.Conn,
	timeout time.Duration,
	timeoutStatus coderws.StatusCode,
	timeoutReason string,
	timeoutStart <-chan struct{},
	timeoutActive func() bool,
	meter *OpenAIWSClientTraffic,
) (coderws.MessageType, []byte, error) {
	if conn == nil {
		return 0, nil, errors.New("openai websocket client connection is nil")
	}
	if controlCtx == nil {
		controlCtx = context.Background()
	}
	reader := openAIWSClientReaderFrom(controlCtx)
	if reader == nil {
		reader = &openAIWSClientReader{conn: conn, traffic: meter}
	} else if meter == nil {
		meter = reader.traffic
	}
	var idleClock *wsUploadIdleClock
	if timeout > 0 {
		idleClock = meter.trackUploadIdle(uploadrate.ProgressFromContext(controlCtx))
	}
	readDone := reader.peek()
	defer func() { reader.pending = nil }()

	var startedAt time.Time
	var timer *time.Timer
	var timeoutCh <-chan time.Time
	startTimeout := func() {
		if timeout <= 0 || (timeoutActive != nil && !timeoutActive()) {
			return
		}
		if idleClock != nil {
			startedAt = idleClock.now()
		}
		if timer == nil {
			timer = time.NewTimer(timeout)
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(timeout)
		}
		timeoutCh = timer.C
	}
	if timeoutActive == nil || timeoutActive() {
		startTimeout()
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	closeAndJoin := func(status coderws.StatusCode, reason string, cause error) (coderws.MessageType, []byte, error) {
		_ = conn.Close(status, reason)
		_ = conn.CloseNow()
		<-readDone
		return 0, nil, NewOpenAIWSClientCloseError(status, reason, cause)
	}

	for {
		select {
		case result := <-readDone:
			return result.messageType, result.payload, meter.normalizeReadError(result.err)
		case <-timeoutStart:
			startTimeout()
		case <-timeoutCh:
			if remaining := idleClock.remaining(startedAt, timeout); remaining > 0 {
				timer.Reset(remaining)
				continue
			}
			return closeAndJoin(timeoutStatus, timeoutReason, context.DeadlineExceeded)
		case <-controlCtx.Done():
			cause := context.Cause(controlCtx)
			if errors.Is(cause, ErrOpenAIWSIngressLeaseLost) {
				return closeAndJoin(
					coderws.StatusTryAgainLater,
					"websocket ingress capacity lease lost; please reconnect",
					cause,
				)
			}
			return closeAndJoin(coderws.StatusGoingAway, "websocket request canceled", cause)
		}
	}
}

func (s *OpenAIGatewayService) readNextOpenAIWSClientTurn(ctx context.Context, reader *openAIWSClientReader, accountID int64) ([]byte, error) {
	idleTimeout := s.openAIWSIngressInterTurnIdleTimeout()
	for {
		msgType, payload, readErr := reader.traffic.ReadClientMessage(
			ctx,
			reader.conn,
			idleTimeout,
			coderws.StatusNormalClosure,
			"websocket idle timeout",
		)
		if readErr != nil {
			var closeErr *OpenAIWSClientCloseError
			if errors.As(readErr, &closeErr) && closeErr.StatusCode() == coderws.StatusNormalClosure {
				logOpenAIWSModeInfo("ingress_ws_inter_turn_idle_timeout account_id=%d timeout_seconds=%d", accountID, int(idleTimeout.Seconds()))
			}
			return nil, readErr
		}
		if id, interrupt := openAIWSInterruptID(payload); interrupt {
			if err := reader.replyIdleInterrupt(ctx, id, s.openAIWSWriteTimeout()); err != nil {
				return nil, err
			}
			continue
		}
		reader.traffic.BeginTurn()
		if msgType != coderws.MessageText && msgType != coderws.MessageBinary {
			return nil, NewOpenAIWSClientCloseError(
				coderws.StatusPolicyViolation,
				fmt.Sprintf("unsupported websocket client message type: %s", msgType.String()),
				nil,
			)
		}
		return payload, nil
	}
}
