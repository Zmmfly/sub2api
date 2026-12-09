package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/requestmodel"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ErrOpenAIWSReselectAccount is internal control flow at a turn boundary.
// It never represents an upstream failure or a downstream close code.
var ErrOpenAIWSReselectAccount = errors.New("select a new account for this websocket turn")

// OpenAIWSAccountBusyError asks the scheduler to move an unsent turn away
// from an account whose bounded slot wait has been exhausted.
type OpenAIWSAccountBusyError struct {
	AccountID int64
}

func (e *OpenAIWSAccountBusyError) Error() string { return ErrOpenAIWSReselectAccount.Error() }
func (e *OpenAIWSAccountBusyError) Unwrap() error { return ErrOpenAIWSReselectAccount }

// OpenAIWSRouteError carries a structured WebSocket error event that keeps the
// downstream connection open so the client can send a corrected turn.
type OpenAIWSRouteError struct {
	Status  int
	Code    string
	Param   string
	Message string
}

func (e *OpenAIWSRouteError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

func openAIWSRouteErrorEvent(err error) []byte {
	code, message, param := "invalid_request_error", "The gateway could not complete this WebSocket turn", ""
	var routeErr *OpenAIWSRouteError
	if errors.As(err, &routeErr) && routeErr != nil {
		code, message, param = routeErr.Code, routeErr.Message, routeErr.Param
	}
	errBody := map[string]any{
		"type":    "invalid_request_error",
		"code":    code,
		"message": message,
	}
	if param != "" {
		errBody["param"] = param
	}
	payload, _ := json.Marshal(map[string]any{"type": "error", "error": errBody})
	return payload
}

// WriteOpenAIWSRouteError writes a structured error event to the client
// WebSocket without closing the connection, returning true if written.
func WriteOpenAIWSRouteError(ctx context.Context, conn *coderws.Conn, code, param, message string) bool {
	if conn == nil {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	payload := openAIWSRouteErrorEvent(&OpenAIWSRouteError{
		Code:    code,
		Param:   param,
		Message: message,
	})
	writeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return WriteOpenAIWSClientMessage(writeCtx, conn, coderws.MessageText, payload) == nil
}

func isOpenAIWSRerouteInputError(err error) bool {
	var input *OpenAIWSRouteError
	return errors.As(err, &input) && input.Code == "full_context_required"
}

func IsOpenAIWSRerouteInputError(err error) bool { return isOpenAIWSRerouteInputError(err) }

func rejectOpenAIWSConflictingFields(payload []byte) error {
	if field, conflict := requestmodel.ConflictingField("application/json", payload); conflict {
		return NewOpenAIWSClientCloseError(
			coderws.StatusPolicyViolation,
			fmt.Sprintf("websocket request payload declares field %.64q more than once", field),
			nil,
		)
	}
	return nil
}

// OpenAIWSModelReroute transfers one as-yet-unsent create to the scheduler.
type OpenAIWSModelReroute struct {
	Payload           []byte
	Model             string
	StartedAt         time.Time
	ExcludedAccountID int64
	history           *openAIWSRouteHistory
}

func (r *OpenAIWSModelReroute) Error() string { return ErrOpenAIWSReselectAccount.Error() }
func (r *OpenAIWSModelReroute) Unwrap() error { return ErrOpenAIWSReselectAccount }

// Upstream response IDs are account-local. Keep the current public transcript
// on this connection so a delta can become full input on another account.
type openAIWSRouteHistory struct {
	mu         sync.Mutex
	request    []byte
	items      []json.RawMessage
	response   string
	complete   bool
	output     openAIWSReplayOutput
	unfinished map[string]bool
}

func (h *openAIWSRouteHistory) begin(body []byte) {
	if h != nil {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.request = body
		h.output = openAIWSReplayOutput{}
		h.unfinished = nil
	}
}

func (h *openAIWSRouteHistory) abortTurn() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.request = nil
	h.output = openAIWSReplayOutput{}
	h.unfinished = nil
}

func openAIWSNormalizeStringInput(raw json.RawMessage) ([]json.RawMessage, error) {
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return nil, err
	}
	item, err := json.Marshal(map[string]any{
		"type":    "message",
		"role":    "user",
		"content": []any{map[string]any{"type": "input_text", "text": text}},
	})
	if err != nil {
		return nil, err
	}
	return []json.RawMessage{item}, nil
}

func openAIWSRouteSameJSON(a, b json.RawMessage) bool {
	if bytes.Equal(bytes.TrimSpace(a), bytes.TrimSpace(b)) {
		return true
	}
	var va, vb any
	if json.Unmarshal(a, &va) != nil || json.Unmarshal(b, &vb) != nil {
		return false
	}
	return reflect.DeepEqual(va, vb)
}

func openAIWSRouteHistoryItemsByID(history []json.RawMessage) map[string]json.RawMessage {
	known := map[string]json.RawMessage{}
	ambiguous := map[string]bool{}
	for _, item := range history {
		var v struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(item, &v)
		if v.ID != "" {
			if prior, exists := known[v.ID]; exists && !openAIWSRouteSameJSON(prior, item) {
				ambiguous[v.ID] = true
			}
			known[v.ID] = item
		}
	}
	for id := range ambiguous {
		delete(known, id)
	}
	return known
}

func openAIWSRouteInput(body []byte) ([]json.RawMessage, error) {
	input := gjson.Get(openAIWSPayloadStringView(body), "input")
	if input.Type == gjson.Null {
		return nil, nil
	}
	if input.Type == gjson.String {
		return openAIWSNormalizeStringInput(openAIWSRawMessageFromResult(body, input))
	}
	items, _, err := openAIWSExtractNormalizedInputSequence(body)
	return items, err
}

// input resolves account-local references before moving a turn. rewrite is
// false for an independent create, whose original wire shape can be retained.
func (h *openAIWSRouteHistory) input(body []byte, retain bool) (items []json.RawMessage, complete, rewrite bool) {
	parent := gjson.GetBytes(body, "previous_response_id").String()
	if parent != "" && (!h.complete || parent != h.response) {
		return nil, false, true
	}
	items, err := openAIWSRouteInput(body)
	if err != nil {
		return nil, false, true
	}
	var known map[string]json.RawMessage
	for i, item := range items {
		if gjson.GetBytes(item, "type").String() == "item_reference" {
			if known == nil {
				known = openAIWSRouteHistoryItemsByID(combineOpenAIWSReplayItems(h.items, items[:i]))
			}
			resolved := known[gjson.GetBytes(item, "id").String()]
			if resolved == nil {
				return nil, false, true
			}
			items[i], rewrite = resolved, true
		} else if known != nil {
			if id := gjson.GetBytes(item, "id").String(); id != "" {
				known[id] = item
			}
		}
		if retain {
			// A small delta must not retain a whole create with a large tool
			// catalog for the lifetime of its descendants.
			items[i] = bytes.Clone(items[i])
		}
	}
	linked := parent != ""
	if !linked && openAIWSRawPayloadHasToolCallOutput(body) {
		coverage := AnalyzeToolCallOutputContextCoverageBytes(body)
		linked = !coverage.ContextCoversAllCallIDs
		if linked && !h.complete {
			return nil, false, true
		}
	}
	items, _ = buildOpenAIWSReplayInputSequenceFromItems(h.items, h.complete, items, true, linked)
	return items, true, rewrite || linked
}

func (h *openAIWSRouteHistory) observe(frame []byte) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.request == nil {
		return
	}
	kind := gjson.GetBytes(frame, "type").String()
	switch kind {
	case "response.output_item.done":
		item := gjson.GetBytes(frame, "item")
		h.output.addItem(item)
		delete(h.unfinished, item.Get("id").String())
	case "response.completed", "response.done", "response.incomplete":
		items, complete, _ := h.input(h.request, true)
		output := gjson.Get(openAIWSPayloadStringView(frame), "response.output")
		if output.IsArray() {
			h.output = openAIWSReplayOutput{} // terminal output includes any interrupt/discard decision
			output.ForEach(func(_, item gjson.Result) bool { h.output.addItem(item); return true })
		} else if len(h.unfinished) > 0 {
			complete = false
		}
		h.items = combineOpenAIWSReplayItems(items, h.output.items)
		h.response = gjson.GetBytes(frame, "response.id").String()
		h.complete = complete && h.response != ""
		h.request = nil
		h.output = openAIWSReplayOutput{}
	case "response.failed", "response.cancelled", "response.canceled", "error":
		h.request = nil
		h.output = openAIWSReplayOutput{}
	default:
		if strings.HasSuffix(kind, ".delta") {
			if h.unfinished == nil {
				h.unfinished = make(map[string]bool)
			}
			h.unfinished[gjson.GetBytes(frame, "item_id").String()] = true
		}
	}
}

// Only a valid response.create for a different public model can transfer
// ownership. Run this on the original client frame, before account rewrites.
func (hooks *OpenAIWSIngressHooks) checkModelReroute(ctx context.Context, body []byte, model string, history *openAIWSRouteHistory) error {
	if hooks == nil || hooks.ResolveTurnRoute == nil || model == "" || model == hooks.InitialRequestModel {
		return nil
	}
	if kind := gjson.GetBytes(body, "type").String(); kind != "" && kind != "response.create" {
		return nil
	}
	if !gjson.ValidBytes(body) {
		return nil // the regular frame validator reports malformed input
	}
	if err := rejectOpenAIWSConflictingFields(body); err != nil {
		return err
	}
	_, err := hooks.ResolveTurnRoute(ctx, model)
	return openAIWSModelRouteError(err, body, model, history)
}

func openAIWSModelRouteError(routeErr error, body []byte, model string, history *openAIWSRouteHistory) error {
	if !errors.Is(routeErr, ErrOpenAIWSReselectAccount) {
		return routeErr
	}
	next, err := prepareOpenAIWSModelReroute(body, model, history)
	if err != nil {
		history.abortTurn()
		return err
	}
	var busy *OpenAIWSAccountBusyError
	if errors.As(routeErr, &busy) {
		next.ExcludedAccountID = busy.AccountID
	}
	return next
}

func (hooks *OpenAIWSIngressHooks) beforeTurn(turn int, body []byte, model string, history *openAIWSRouteHistory) error {
	if hooks == nil || hooks.BeforeTurn == nil {
		return nil
	}
	return openAIWSModelRouteError(hooks.BeforeTurn(turn), body, model, history)
}

func prepareOpenAIWSModelReroute(body []byte, model string, history *openAIWSRouteHistory) (*OpenAIWSModelReroute, error) {
	var err error
	if gjson.GetBytes(body, "model").String() == "" {
		body, err = sjson.SetBytes(body, "model", model)
		if err != nil {
			return nil, err
		}
	}
	if history != nil {
		history.mu.Lock()
		defer history.mu.Unlock()
		items, complete, rewrite := history.input(body, false)
		if complete && rewrite {
			body, complete, err = buildOpenAIWSCurrentTurnRetryPayload(body, items, true, model)
			if err != nil {
				return nil, err
			}
		}
		if !complete {
			return nil, &OpenAIWSRouteError{
				Status:  http.StatusBadRequest,
				Code:    "full_context_required",
				Param:   "input",
				Message: "Send the full input for this model without previous_response_id",
			}
		}
	}
	return &OpenAIWSModelReroute{Payload: body, Model: model, StartedAt: time.Now(), history: history}, nil
}

// ReadOpenAIWSRouteRetry waits on the existing downstream after a routing
// error. Until another account accepts a turn the previous transcript is
// still the one that owns any continuation received here.
func (s *OpenAIGatewayService) ReadOpenAIWSRouteRetry(ctx context.Context, c *gin.Context, conn *coderws.Conn, previous *OpenAIWSModelReroute, lastAcceptedModel string) (*OpenAIWSModelReroute, error) {
	ctx = withOpenAIWSClientReader(ctx, c, conn)
	reader := openAIWSClientReaderFrom(ctx)
	var history *openAIWSRouteHistory
	if previous != nil {
		history = previous.history
	}
	for {
		body, err := s.readNextOpenAIWSClientTurn(ctx, reader, 0)
		if err != nil {
			return nil, err
		}
		kind := strings.TrimSpace(gjson.GetBytes(body, "type").String())
		if !gjson.ValidBytes(body) || (kind != "" && kind != "response.create") {
			return nil, NewOpenAIWSClientCloseError(coderws.StatusPolicyViolation, "expected response.create", nil)
		}
		if err := rejectOpenAIWSConflictingFields(body); err != nil {
			return nil, err
		}
		model := strings.TrimSpace(gjson.GetBytes(body, "model").String())
		if model == "" {
			model = lastAcceptedModel
		}
		next, err := prepareOpenAIWSModelReroute(body, model, history)
		if !isOpenAIWSRerouteInputError(err) {
			return next, err
		}
		writeCtx, cancel := context.WithTimeout(ctx, s.openAIWSWriteTimeout())
		err = reader.traffic.WriteClientMessage(writeCtx, conn, coderws.MessageText, openAIWSRouteErrorEvent(err))
		cancel()
		reader.traffic.EndTurn()
		if err != nil {
			return nil, err
		}
	}
}
