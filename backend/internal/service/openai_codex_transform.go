package service

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var codexModelMap = map[string]string{
	"gpt-6.3-astra":        "gpt-6.3-astra",
	"gpt-6.2-sol":          "gpt-6.2-sol",
	"gpt-6.2-astra":        "gpt-6.2-astra",
	"gpt-6.1-terra":        "gpt-6.1-terra",
	"gpt-6.1-sol":          "gpt-6.1-sol",
	"gpt-6-sol":            "gpt-6-sol",
	"gpt-6-luna":           "gpt-6-luna",
	"gpt-6-astra":          "gpt-6-astra",
	"gpt-5.6-sol":          "gpt-5.6-sol",
	"gpt-5.6-terra":        "gpt-5.6-terra",
	"gpt-5.6-luna":         "gpt-5.6-luna",
	"gpt-5.5":              "gpt-5.5",
	"gpt-5.5-pro":          "gpt-5.5-pro",
	"codex-auto-review":    "codex-auto-review",
	"gpt-5.4":              "gpt-5.4",
	"gpt-5.4-mini":         "gpt-5.4-mini",
	"gpt-5.4-none":         "gpt-5.4",
	"gpt-5.4-low":          "gpt-5.4",
	"gpt-5.4-medium":       "gpt-5.4",
	"gpt-5.4-high":         "gpt-5.4",
	"gpt-5.4-xhigh":        "gpt-5.4",
	"gpt-5.4-chat-latest":  "gpt-5.4",
	"gpt-5.3":              "gpt-5.3-codex",
	"gpt-5.3-none":         "gpt-5.3-codex",
	"gpt-5.3-low":          "gpt-5.3-codex",
	"gpt-5.3-medium":       "gpt-5.3-codex",
	"gpt-5.3-high":         "gpt-5.3-codex",
	"gpt-5.3-xhigh":        "gpt-5.3-codex",
	"gpt-5.3-codex":        "gpt-5.3-codex",
	"gpt-5.3-codex-spark":  "gpt-5.3-codex-spark",
	"gpt-5.3-codex-low":    "gpt-5.3-codex",
	"gpt-5.3-codex-medium": "gpt-5.3-codex",
	"gpt-5.3-codex-high":   "gpt-5.3-codex",
	"gpt-5.3-codex-xhigh":  "gpt-5.3-codex",
	"gpt-5.2":              "gpt-5.2",
	"gpt-5.2-none":         "gpt-5.2",
	"gpt-5.2-low":          "gpt-5.2",
	"gpt-5.2-medium":       "gpt-5.2",
	"gpt-5.2-high":         "gpt-5.2",
	"gpt-5.2-xhigh":        "gpt-5.2",
	"gpt-5":                "gpt-5.4",
	"gpt-5-mini":           "gpt-5.4",
	"gpt-5-nano":           "gpt-5.4",
	"gpt-5.1":              "gpt-5.4",
	"gpt-5.1-codex":        "gpt-5.3-codex",
	"gpt-5.1-codex-max":    "gpt-5.3-codex",
	"gpt-5.1-codex-mini":   "gpt-5.3-codex",
	"gpt-5.2-codex":        "gpt-5.2",
	"codex-mini-latest":    "gpt-5.3-codex",
	"gpt-5-codex":          "gpt-5.3-codex",
}

var codexVersionModelPrefixes = []struct {
	prefix string
	target string
}{
	{prefix: "gpt-6.1-terra", target: "gpt-6.1-terra"},
	{prefix: "gpt-6.3-astra", target: "gpt-6.3-astra"},
	{prefix: "gpt-6.2-sol", target: "gpt-6.2-sol"},
	{prefix: "gpt-6.2-astra", target: "gpt-6.2-astra"},
	{prefix: "gpt-6.1-sol", target: "gpt-6.1-sol"},
	{prefix: "gpt-6-sol", target: "gpt-6-sol"},
	{prefix: "gpt-6-luna", target: "gpt-6-luna"},
	{prefix: "gpt-5.6-sol", target: "gpt-5.6-sol"},
	{prefix: "gpt-5.6-terra", target: "gpt-5.6-terra"},
	{prefix: "gpt-5.6-luna", target: "gpt-5.6-luna"},
	{prefix: "gpt-5.3-codex-spark", target: "gpt-5.3-codex-spark"},
	{prefix: "gpt-5.3-codex", target: "gpt-5.3-codex"},
	{prefix: "gpt-5.4-mini", target: "gpt-5.4-mini"},
	{prefix: "gpt-5.4-nano", target: "gpt-5.4-nano"},
	{prefix: "gpt-5.5-pro", target: "gpt-5.5-pro"},
	{prefix: "gpt-5.5", target: "gpt-5.5"},
	{prefix: "gpt-5.4", target: "gpt-5.4"},
	{prefix: "gpt-5.2", target: "gpt-5.2"},
}

type codexTransformResult struct {
	Modified        bool
	NormalizedModel string
	PromptCacheKey  string
	ToolNameReverse map[string]string
	Error           error
}

type codexOAuthTransformOptions struct {
	IsCodexCLI                          bool
	IsCompact                           bool
	SkipDefaultInstructions             bool
	PreserveToolCallIDs                 bool
	OmitPromotedSystemMessagesFromInput bool
	// ResponsesLite selects where an injected hosted tool is declared.
	ResponsesLite bool
}

const (
	codexCallIDMaxLength = 64
	codexCallIDPrefix    = "fc_"
)

func normalizeCodexCallID(id string) string {
	return normalizeCodexCallIDForItemType("function_call", id)
}

func normalizeCodexCallIDForItemType(itemType, id string) string {
	prefix := openAIResponsesToolCallIDPrefix(itemType) + "_"
	candidate := id
	switch {
	case id == "":
		return ""
	case strings.HasPrefix(id, strings.TrimSuffix(prefix, "_")):
	case strings.HasPrefix(id, "call_"):
		candidate = prefix + strings.TrimPrefix(id, "call_")
	default:
		candidate = prefix + trimOpenAIResponsesKnownCallIDPrefix(id)
	}
	if len(candidate) <= codexCallIDMaxLength {
		return candidate
	}
	return compactCodexCallIDForItemType(itemType, candidate)
}

func compactCodexCallIDForItemType(itemType, id string) string {
	prefix := openAIResponsesToolCallIDPrefix(itemType) + "_"
	digest := sha256.Sum256([]byte("sub2api:codex-call-id:v1:" + id))
	encoded := hex.EncodeToString(digest[:])
	return prefix + encoded[:codexCallIDMaxLength-len(prefix)]
}

func trimOpenAIResponsesKnownCallIDPrefix(id string) string {
	for _, prefix := range []string{"fc_", "ctc_", "tsc_"} {
		if strings.HasPrefix(id, prefix) {
			return strings.TrimPrefix(id, prefix)
		}
	}
	return id
}

const codexImageGenerationFunctionToolName = "image_gen.imagegen"

const (
	codexImageGenerationBridgeMarker = "<sub2api-codex-image-generation>"
	codexImageGenerationBridgeText   = codexImageGenerationBridgeMarker + "\nWhen the user asks for raster image generation or editing, use the OpenAI Responses native `image_generation` tool attached to this request. The local Codex client may not expose an `image_gen` namespace, but that does not mean image generation is unavailable. Do not ask the user to switch to CLI fallback solely because `image_gen` is absent.\n</sub2api-codex-image-generation>"
	codexSparkImageUnsupportedMarker = "<sub2api-codex-spark-image-unsupported>"
	codexSparkImageUnsupportedText   = codexSparkImageUnsupportedMarker + "\nThe current model is gpt-5.3-codex-spark, which does not support image generation, image editing, image input, the `image_generation` tool, or Codex `image_gen`/`$imagegen` workflows. If the user asks for image generation or image editing, clearly explain this model limitation and ask them to switch to a non-Spark Codex model such as gpt-5.3-codex or gpt-5.4. Do not claim that the local environment merely lacks image_gen tooling, and do not suggest CLI fallback as the primary fix while the model remains Spark.\n</sub2api-codex-spark-image-unsupported>"
)

var openAIChatGPTInternalUnsupportedFields = []string{
	"chat_template_kwargs",
	"user",
	"metadata",
	"prompt_cache_retention",
	"safety_identifier",
	"stream_options",
	"truncation",
	"stop_sequences",
}

var openAICodexOAuthUnsupportedFields = append([]string{
	"max_output_tokens",
	"max_completion_tokens",
	"temperature",
	"top_p",
	"frequency_penalty",
	"presence_penalty",
}, openAIChatGPTInternalUnsupportedFields...)

func applyCodexOAuthTransform(reqBody map[string]any, isCodexCLI bool, isCompact bool) codexTransformResult {
	return applyCodexOAuthTransformWithOptions(reqBody, codexOAuthTransformOptions{
		IsCodexCLI: isCodexCLI,
		IsCompact:  isCompact,
	})
}

func applyCodexOAuthTransformWithOptions(reqBody map[string]any, opts codexOAuthTransformOptions) codexTransformResult {
	result := codexTransformResult{}
	if normalizeOpenAIOAuthResponsesCompatibilityFields(reqBody) {
		result.Modified = true
	}
	// 工具续链需求会影响存储策略与 input 过滤逻辑。
	needsToolContinuation := NeedsToolContinuation(reqBody)

	model := ""
	if v, ok := reqBody["model"].(string); ok {
		model = v
	}
	normalizedModel := strings.TrimSpace(model)
	if normalizedModel != "" {
		if model != normalizedModel {
			reqBody["model"] = normalizedModel
			result.Modified = true
		}
		result.NormalizedModel = normalizedModel
	}

	if opts.IsCompact {
		if _, ok := reqBody["store"]; ok {
			delete(reqBody, "store")
			result.Modified = true
		}
		if _, ok := reqBody["stream"]; ok {
			delete(reqBody, "stream")
			result.Modified = true
		}
	} else {
		// OAuth 走 ChatGPT internal API 时，store 必须为 false；显式 true 也会强制覆盖。
		// 避免上游返回 "Store must be set to false"。
		if v, ok := reqBody["store"].(bool); !ok || v {
			reqBody["store"] = false
			result.Modified = true
		}
		if v, ok := reqBody["stream"].(bool); !ok || !v {
			reqBody["stream"] = true
			result.Modified = true
		}
	}

	// Strip parameters unsupported by ChatGPT internal Codex endpoint.
	for _, key := range openAICodexOAuthUnsupportedFields {
		if _, ok := reqBody[key]; ok {
			delete(reqBody, key)
			result.Modified = true
		}
	}

	// 请求带 reasoning 时补齐 include:["reasoning.encrypted_content"]，与真实 Codex 对齐
	// （compact 端点形态不同，单独处理，此处跳过）。
	if !opts.IsCompact && ensureCodexReasoningInclude(reqBody) {
		result.Modified = true
	}

	// 兼容遗留的 functions 和 function_call，转换为 tools 和 tool_choice
	if functionsRaw, ok := reqBody["functions"]; ok {
		if functions, k := functionsRaw.([]any); k {
			tools := make([]any, 0, len(functions))
			for _, f := range functions {
				tools = append(tools, map[string]any{
					"type":     "function",
					"function": f,
				})
			}
			reqBody["tools"] = tools
		}
		delete(reqBody, "functions")
		result.Modified = true
	}

	if fcRaw, ok := reqBody["function_call"]; ok {
		if fcStr, ok := fcRaw.(string); ok {
			// e.g. "auto", "none"
			reqBody["tool_choice"] = fcStr
		} else if fcObj, ok := fcRaw.(map[string]any); ok {
			// e.g. {"name": "my_func"}
			if name, ok := fcObj["name"].(string); ok && strings.TrimSpace(name) != "" {
				reqBody["tool_choice"] = map[string]any{
					"type": "function",
					"name": name,
				}
			}
		}
		delete(reqBody, "function_call")
		result.Modified = true
	}

	if normalizeCodexTools(reqBody) {
		result.Modified = true
	}
	// Collect aliases only after prompt/functions/function_call compatibility
	// has produced the final Responses protocol nodes. Otherwise references
	// introduced by those migrations can retain the reserved name.
	toolNameReverse, toolNamesChanged, err := aliasOpenAIOAuthReservedToolNames(reqBody)
	if err != nil {
		result.Error = err
		return result
	}
	result.ToolNameReverse = toolNameReverse
	if toolNamesChanged {
		result.Modified = true
	}
	if normalizeCodexToolChoice(reqBody) {
		result.Modified = true
	}

	if v, ok := reqBody["prompt_cache_key"].(string); ok {
		result.PromptCacheKey = strings.TrimSpace(v)
		if isOpenAICompatMessagesBridgeRequestBody(reqBody) {
			delete(reqBody, "prompt_cache_key")
			result.Modified = true
		}
	}

	// ChatGPT internal Codex endpoint does not accept role:"system".
	// Mirror its text into instructions because Codex OAuth requires it. Some
	// callers must also keep the guidance in input as developer (notably
	// Responses JSON object mode), while Chat Completions compatibility can
	// omit text-only messages after promoting them losslessly.
	if extractSystemMessagesFromInput(reqBody, opts.OmitPromotedSystemMessagesFromInput) {
		result.Modified = true
	}

	// instructions 处理逻辑：根据是否是 Codex CLI 分别调用不同方法
	if !opts.SkipDefaultInstructions && applyInstructions(reqBody, opts.IsCodexCLI) {
		result.Modified = true
	}
	if isCodexSparkModel(normalizedModel) && applyCodexSparkImageUnsupportedInstructions(reqBody) {
		result.Modified = true
	}
	// gpt-5.3-codex-spark rejects the image_generation tool upstream (HTTP 400,
	// param=tools); Codex CLI advertises it by default, so strip it for spark.
	if isCodexSparkModel(normalizedModel) && stripCodexSparkImageGenerationTools(reqBody) {
		result.Modified = true
	}

	// 续链场景保留 item_reference 与 id，避免 call_id 上下文丢失。
	if input, ok := reqBody["input"].([]any); ok {
		if normalizedInput, modified := normalizeCodexToolRoleMessages(input); modified {
			input = normalizedInput
			result.Modified = true
		}
		if normalizedInput, modified := normalizeCodexMessageContentText(input); modified {
			input = normalizedInput
			result.Modified = true
		}
		input = filterCodexInputWithOptions(input, codexInputFilterOptions{
			PreserveReferences: needsToolContinuation,
			PreserveCallIDs:    opts.PreserveToolCallIDs,
		})
		reqBody["input"] = input
		result.Modified = true
	} else if inputStr, ok := reqBody["input"].(string); ok {
		// ChatGPT codex endpoint requires input to be a list, not a string.
		// Convert string input to the expected message array format.
		trimmed := strings.TrimSpace(inputStr)
		if trimmed != "" {
			reqBody["input"] = []any{
				map[string]any{
					"type":    "message",
					"role":    "user",
					"content": inputStr,
				},
			}
		} else {
			reqBody["input"] = []any{}
		}
		result.Modified = true
	}

	// Runs after input filtering so it sees the final replayed history. The
	// compact endpoint has its own wire shape and is left untouched.
	if !opts.IsCompact && ensureOpenAIOAuthWebSearchToolForHistory(reqBody, opts.ResponsesLite) {
		result.Modified = true
	}

	return result
}

func normalizeCodexToolChoice(reqBody map[string]any) bool {
	choice, ok := reqBody["tool_choice"]
	if !ok || choice == nil {
		return false
	}
	choiceMap, ok := choice.(map[string]any)
	if !ok {
		return false
	}
	choiceType := strings.TrimSpace(firstNonEmptyString(choiceMap["type"]))
	if choiceType == "" {
		return false
	}
	if choiceType == "allowed_tools" {
		// This is a selection policy, not a declared tool type. Preserve it for
		// upstream validation (including references to input.additional_tools);
		// falling back to auto would silently discard the caller's restriction.
		return false
	}
	modified := false
	if choiceType == "function" {
		name := strings.TrimSpace(firstNonEmptyString(choiceMap["name"]))
		if name == "" {
			if function, ok := choiceMap["function"].(map[string]any); ok {
				name = strings.TrimSpace(firstNonEmptyString(function["name"]))
			}
		}
		if name == "" {
			reqBody["tool_choice"] = "auto"
			return true
		}
		if strings.TrimSpace(firstNonEmptyString(choiceMap["name"])) != name {
			choiceMap["name"] = name
			modified = true
		}
		if _, ok := choiceMap["function"]; ok {
			delete(choiceMap, "function")
			modified = true
		}
		if !codexToolsContainFunctionName(reqBody["tools"], name) {
			reqBody["tool_choice"] = "auto"
			return true
		}
		return modified
	}
	if codexToolsContainType(reqBody["tools"], choiceType) || codexInputAdditionalToolsContainType(reqBody["input"], choiceType) {
		return modified
	}
	reqBody["tool_choice"] = "auto"
	return true
}

func codexInputAdditionalToolsContainType(rawInput any, toolType string) bool {
	input, ok := rawInput.([]any)
	if !ok || strings.TrimSpace(toolType) == "" {
		return false
	}
	for _, rawItem := range input {
		item, ok := rawItem.(map[string]any)
		if !ok || strings.TrimSpace(firstNonEmptyString(item["type"])) != "additional_tools" {
			continue
		}
		if codexToolsContainType(item["tools"], toolType) {
			return true
		}
	}
	return false
}

func codexToolsContainType(rawTools any, toolType string) bool {
	tools, ok := rawTools.([]any)
	if !ok || strings.TrimSpace(toolType) == "" {
		return false
	}
	for _, rawTool := range tools {
		tool, ok := rawTool.(map[string]any)
		if !ok {
			continue
		}
		if strings.TrimSpace(firstNonEmptyString(tool["type"])) == toolType {
			return true
		}
	}
	return false
}

func codexToolsContainFunctionName(rawTools any, name string) bool {
	tools, ok := rawTools.([]any)
	if !ok || strings.TrimSpace(name) == "" {
		return false
	}
	normalizedName := strings.TrimSpace(name)
	for _, rawTool := range tools {
		tool, ok := rawTool.(map[string]any)
		if !ok {
			continue
		}
		if strings.TrimSpace(firstNonEmptyString(tool["type"])) != "function" {
			continue
		}
		toolName := strings.TrimSpace(firstNonEmptyString(tool["name"]))
		if toolName == "" {
			if function, ok := tool["function"].(map[string]any); ok {
				toolName = strings.TrimSpace(firstNonEmptyString(function["name"]))
			}
		}
		if toolName == normalizedName {
			return true
		}
	}
	return false
}

func normalizeCodexToolRoleMessages(input []any) ([]any, bool) {
	if len(input) == 0 {
		return input, false
	}

	modified := false
	normalized := make([]any, 0, len(input))
	for _, item := range input {
		m, ok := item.(map[string]any)
		if !ok {
			normalized = append(normalized, item)
			continue
		}
		role, _ := m["role"].(string)
		if strings.TrimSpace(role) != "tool" {
			normalized = append(normalized, item)
			continue
		}

		callID := firstNonEmptyString(m["call_id"], m["tool_call_id"], m["id"])
		callID = strings.TrimSpace(callID)
		if callID == "" {
			// Responses does not accept role:"tool". If no call id is available,
			// preserve the text as a user message instead of sending invalid input.
			fallback := make(map[string]any, len(m))
			for key, value := range m {
				fallback[key] = value
			}
			fallback["role"] = "user"
			delete(fallback, "tool_call_id")
			normalized = append(normalized, fallback)
			modified = true
			continue
		}

		output := extractTextFromContent(m["content"])
		if output == "" {
			if value, ok := m["output"].(string); ok {
				output = value
			}
		}
		if output == "" && m["content"] != nil {
			if b, err := json.Marshal(m["content"]); err == nil {
				output = string(b)
			}
		}

		normalized = append(normalized, map[string]any{
			"type":    "function_call_output",
			"call_id": callID,
			"output":  output,
		})
		modified = true
	}
	if !modified {
		return input, false
	}
	return normalized, true
}

func normalizeCodexMessageContentText(input []any) ([]any, bool) {
	if len(input) == 0 {
		return input, false
	}

	modified := false
	normalized := make([]any, 0, len(input))
	for _, item := range input {
		m, ok := item.(map[string]any)
		if !ok || strings.TrimSpace(firstNonEmptyString(m["type"])) != "message" {
			normalized = append(normalized, item)
			continue
		}
		parts, ok := m["content"].([]any)
		if !ok {
			normalized = append(normalized, item)
			continue
		}

		var newItem map[string]any
		var newParts []any
		ensureItemCopy := func() {
			if newItem != nil {
				return
			}
			newItem = make(map[string]any, len(m))
			for key, value := range m {
				newItem[key] = value
			}
			newParts = make([]any, len(parts))
			copy(newParts, parts)
		}

		for i, rawPart := range parts {
			part, ok := rawPart.(map[string]any)
			if !ok {
				continue
			}
			text, hasText := part["text"]
			if !hasText {
				continue
			}
			if _, ok := text.(string); ok {
				continue
			}

			ensureItemCopy()
			newPart := make(map[string]any, len(part))
			for key, value := range part {
				newPart[key] = value
			}
			newPart["text"] = stringifyCodexContentText(text)
			newParts[i] = newPart
			modified = true
		}

		if newItem != nil {
			newItem["content"] = newParts
			normalized = append(normalized, newItem)
			continue
		}
		normalized = append(normalized, item)
	}
	if !modified {
		return input, false
	}
	return normalized, true
}

func stringifyCodexContentText(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case nil:
		return ""
	default:
		if b, err := json.Marshal(v); err == nil {
			return string(b)
		}
		return fmt.Sprint(v)
	}
}

func normalizeCodexModel(model string) string {
	model = strings.TrimSpace(model)
	if model == "" {
		return "gpt-5.4"
	}
	if mapped, ok := normalizeKnownCodexModel(model); ok {
		return mapped
	}
	return model
}

func normalizeKnownCodexModel(model string) (string, bool) {
	model = strings.TrimSpace(model)
	if model == "" {
		return "", false
	}
	if isOpenAIImageGenerationModel(model) {
		return model, true
	}

	modelID := lastOpenAIModelSegment(model)

	if normalized := canonicalizeOpenAIModelAliasSpelling(modelID); normalized != "" {
		modelID = normalized
	}
	if mapped := normalizeKnownOpenAICodexModel(modelID); mapped != "" {
		return mapped, true
	}
	key := codexModelLookupKey(modelID)
	if key == "" {
		return "", false
	}
	if mapped := getNormalizedCodexModel(key); mapped != "" {
		return mapped, true
	}
	for _, item := range codexVersionModelPrefixes {
		if key == item.prefix {
			return item.target, true
		}
		suffix, ok := strings.CutPrefix(key, item.prefix+"-")
		if ok && isKnownCodexModelSuffix(suffix) {
			return item.target, true
		}
	}
	return "", false
}

func codexModelLookupKey(modelID string) string {
	modelID = strings.TrimSpace(modelID)
	if modelID == "" {
		return ""
	}
	if strings.Contains(modelID, "/") {
		parts := strings.Split(modelID, "/")
		modelID = parts[len(parts)-1]
	}
	return strings.ToLower(strings.Join(strings.Fields(modelID), "-"))
}

func isKnownCodexModelSuffix(suffix string) bool {
	switch suffix {
	case "none", "minimal", "low", "medium", "high", "xhigh":
		return true
	}
	return isCodexDateSuffix(suffix)
}

func isCodexDateSuffix(suffix string) bool {
	parts := strings.Split(suffix, "-")
	if len(parts) != 3 || len(parts[0]) != 4 || len(parts[1]) != 2 || len(parts[2]) != 2 {
		return false
	}
	for _, part := range parts {
		for _, r := range part {
			if r < '0' || r > '9' {
				return false
			}
		}
	}
	return true
}

func isCodexSparkModel(model string) bool {
	return normalizeCodexModel(model) == "gpt-5.3-codex-spark"
}

func hasOpenAIImageGenerationTool(reqBody map[string]any) bool {
	if toolsContainImageGeneration(reqBody["tools"]) {
		return true
	}
	return inputContainsImageGenerationTool(reqBody["input"])
}

func hasCodexImageGenerationFunctionTool(reqBody map[string]any) bool {
	return len(reqBody) > 0 &&
		codexToolsContainFunctionName(reqBody["tools"], codexImageGenerationFunctionToolName)
}

func toolsContainImageGeneration(rawTools any) bool {
	if rawTools == nil {
		return false
	}
	tools, ok := rawTools.([]any)
	if !ok {
		return false
	}
	for _, rawTool := range tools {
		toolMap, ok := rawTool.(map[string]any)
		if !ok {
			continue
		}
		if isOpenAIImageGenerationToolMap(toolMap) {
			return true
		}
	}
	return false
}

func isOpenAIImageGenerationToolMap(tool map[string]any) bool {
	return isOpenAIImageGenerationType(firstNonEmptyString(tool["type"])) ||
		isImageGenNamespaceToolMap(tool)
}

func isImageGenNamespaceToolMap(tool map[string]any) bool {
	return strings.TrimSpace(firstNonEmptyString(tool["type"])) == "namespace" &&
		isOpenAIImageGenNamespaceName(firstNonEmptyString(tool["name"]))
}

func inputContainsImageGenerationTool(rawInput any) bool {
	input, ok := rawInput.([]any)
	if !ok {
		return false
	}
	for _, rawItem := range input {
		item, ok := rawItem.(map[string]any)
		if !ok {
			continue
		}
		if strings.TrimSpace(firstNonEmptyString(item["type"])) != "additional_tools" {
			continue
		}
		if toolsContainImageGeneration(item["tools"]) {
			return true
		}
	}
	return false
}

// stripOpenAIImageGenerationTools keeps account-level strip policy symmetric
// across standard Responses tools, Responses Lite additional_tools, and tool_choice.
func stripOpenAIImageGenerationTools(reqBody map[string]any) bool {
	if reqBody == nil {
		return false
	}
	modified := stripOpenAIImageGenerationToolList(reqBody, "tools")
	if stripOpenAIImageGenerationToolsFromInput(reqBody) {
		modified = true
	}
	if openAIAnyToolChoiceSelectsImageGeneration(reqBody["tool_choice"]) {
		delete(reqBody, "tool_choice")
		modified = true
	}
	return modified
}

func stripOpenAIImageGenerationToolList(container map[string]any, key string) bool {
	rawTools, ok := container[key]
	if !ok || rawTools == nil {
		return false
	}
	tools, ok := rawTools.([]any)
	if !ok {
		return false
	}
	filtered := make([]any, 0, len(tools))
	removed := false
	for _, rawTool := range tools {
		if toolMap, ok := rawTool.(map[string]any); ok && isOpenAIImageGenerationToolMap(toolMap) {
			removed = true
			continue
		}
		filtered = append(filtered, rawTool)
	}
	if !removed {
		return false
	}
	if len(filtered) == 0 {
		delete(container, key)
	} else {
		container[key] = filtered
	}
	return true
}

func stripOpenAIImageGenerationToolsFromInput(reqBody map[string]any) bool {
	input, ok := reqBody["input"].([]any)
	if !ok {
		return false
	}

	filteredInput := make([]any, 0, len(input))
	modified := false
	for _, rawItem := range input {
		item, ok := rawItem.(map[string]any)
		if !ok || strings.TrimSpace(firstNonEmptyString(item["type"])) != "additional_tools" {
			filteredInput = append(filteredInput, rawItem)
			continue
		}
		if !stripOpenAIImageGenerationToolList(item, "tools") {
			filteredInput = append(filteredInput, rawItem)
			continue
		}
		modified = true
		if _, hasTools := item["tools"]; hasTools {
			filteredInput = append(filteredInput, rawItem)
		}
		// An empty additional_tools carrier is not useful upstream; drop the item
		// after its only declared capability has been removed.
	}
	if modified {
		reqBody["input"] = filteredInput
	}
	return modified
}

// stripOpenAIImageGenerationToolsFromRawPayload is the shared adapter for paths
// that forward raw HTTP or WebSocket payloads without the normal request map.
func stripOpenAIImageGenerationToolsFromRawPayload(payload []byte) ([]byte, bool, error) {
	if !openAIRequestBodyHasImageGenerationDeclaration(payload) {
		if json.Valid(payload) {
			return payload, false, nil
		}
		var invalidPayload map[string]any
		return payload, false, json.Unmarshal(payload, &invalidPayload)
	}
	payloadMap := make(map[string]any)
	if err := json.Unmarshal(payload, &payloadMap); err != nil {
		return payload, false, err
	}
	if !stripOpenAIImageGenerationTools(payloadMap) {
		return payload, false, nil
	}
	rebuilt, err := json.Marshal(payloadMap)
	if err != nil {
		return payload, false, err
	}
	return rebuilt, true, nil
}

// stripCodexSparkImageGenerationTools removes image tool declarations and choices.
// gpt-5.3-codex-spark rejects those capabilities upstream, while Codex clients may
// advertise them by default.
func stripCodexSparkImageGenerationTools(reqBody map[string]any) bool {
	return stripOpenAIImageGenerationTools(reqBody)
}

func hasOpenAIInputImage(reqBody map[string]any) bool {
	if reqBody == nil {
		return false
	}
	return hasOpenAIInputImageValue(reqBody["input"]) || hasOpenAIInputImageValue(reqBody["messages"])
}

func hasOpenAIInputImageValue(value any) bool {
	switch v := value.(type) {
	case []any:
		for _, item := range v {
			if hasOpenAIInputImageValue(item) {
				return true
			}
		}
	case map[string]any:
		if strings.TrimSpace(firstNonEmptyString(v["type"])) == "input_image" {
			return true
		}
		if _, ok := v["image_url"]; ok {
			return true
		}
		return hasOpenAIInputImageValue(v["content"])
	}
	return false
}

func validateCodexSparkInput(reqBody map[string]any, model string) error {
	if !isCodexSparkModel(model) || !hasOpenAIInputImage(reqBody) {
		return nil
	}
	return fmt.Errorf("model %q does not support image input", strings.TrimSpace(model))
}

func normalizeOpenAIResponsesImageGenerationTools(reqBody map[string]any) bool {
	rawTools, ok := reqBody["tools"]
	if !ok || rawTools == nil {
		return false
	}
	tools, ok := rawTools.([]any)
	if !ok {
		return false
	}

	modified := false
	for _, rawTool := range tools {
		toolMap, ok := rawTool.(map[string]any)
		if !ok || strings.TrimSpace(firstNonEmptyString(toolMap["type"])) != "image_generation" {
			continue
		}
		if _, ok := toolMap["output_format"]; !ok {
			if value := strings.TrimSpace(firstNonEmptyString(toolMap["format"])); value != "" {
				toolMap["output_format"] = value
				modified = true
			}
		}
		if _, ok := toolMap["output_compression"]; !ok {
			if value, exists := toolMap["compression"]; exists && value != nil {
				toolMap["output_compression"] = value
				modified = true
			}
		}
		if _, ok := toolMap["format"]; ok {
			delete(toolMap, "format")
			modified = true
		}
		if _, ok := toolMap["compression"]; ok {
			delete(toolMap, "compression")
			modified = true
		}
		imageModel := strings.ToLower(strings.TrimSpace(firstNonEmptyString(toolMap["model"])))
		if strings.HasPrefix(imageModel, "gpt-image-2") {
			if _, ok := toolMap["input_fidelity"]; ok {
				delete(toolMap, "input_fidelity")
				modified = true
			}
		}
	}
	return modified
}

func normalizeOpenAIResponseFormatSchemas(reqBody map[string]any) bool {
	if reqBody == nil {
		return false
	}
	modified := false
	normalizeFormat := func(format map[string]any) {
		if format == nil || strings.TrimSpace(firstNonEmptyString(format["type"])) != "json_schema" {
			return
		}
		if schema, ok := format["schema"].(map[string]any); ok && normalizeOpenAIResponseJSONSchema(schema) {
			modified = true
		}
		if jsonSchema, ok := format["json_schema"].(map[string]any); ok {
			if schema, ok := jsonSchema["schema"].(map[string]any); ok && normalizeOpenAIResponseJSONSchema(schema) {
				modified = true
			}
		}
	}
	if text, ok := reqBody["text"].(map[string]any); ok {
		if format, ok := text["format"].(map[string]any); ok {
			normalizeFormat(format)
		}
	}
	if responseFormat, ok := reqBody["response_format"].(map[string]any); ok {
		normalizeFormat(responseFormat)
	}
	return modified
}

func normalizeOpenAIResponseJSONSchema(schema map[string]any) bool {
	if schema == nil {
		return false
	}
	modified := false
	for _, key := range []string{"uniqueItems", "minProperties"} {
		if _, exists := schema[key]; exists {
			delete(schema, key)
			modified = true
		}
	}
	if rawType, exists := schema["type"]; !exists || rawType == nil {
		switch {
		case schema["properties"] != nil:
			schema["type"] = "object"
			modified = true
		case schema["items"] != nil:
			schema["type"] = "array"
			modified = true
		}
	}
	if properties, ok := schema["properties"].(map[string]any); ok {
		for _, raw := range properties {
			if child, ok := raw.(map[string]any); ok && normalizeOpenAIResponseJSONSchema(child) {
				modified = true
			}
		}
	}
	switch items := schema["items"].(type) {
	case map[string]any:
		if normalizeOpenAIResponseJSONSchema(items) {
			modified = true
		}
	case []any:
		for _, raw := range items {
			if child, ok := raw.(map[string]any); ok && normalizeOpenAIResponseJSONSchema(child) {
				modified = true
			}
		}
	}
	for _, key := range []string{
		"additionalProperties",
		"additionalItems",
		"contains",
		"not",
		"if",
		"then",
		"else",
		"propertyNames",
		"unevaluatedProperties",
		"unevaluatedItems",
	} {
		if child, ok := schema[key].(map[string]any); ok && normalizeOpenAIResponseJSONSchema(child) {
			modified = true
		}
	}
	for _, key := range []string{"anyOf", "oneOf", "allOf", "prefixItems"} {
		children, _ := schema[key].([]any)
		for _, raw := range children {
			if child, ok := raw.(map[string]any); ok && normalizeOpenAIResponseJSONSchema(child) {
				modified = true
			}
		}
	}
	for _, key := range []string{"$defs", "definitions", "patternProperties", "dependentSchemas"} {
		children, _ := schema[key].(map[string]any)
		for _, raw := range children {
			if child, ok := raw.(map[string]any); ok && normalizeOpenAIResponseJSONSchema(child) {
				modified = true
			}
		}
	}
	if dependencies, ok := schema["dependencies"].(map[string]any); ok {
		for _, raw := range dependencies {
			if child, ok := raw.(map[string]any); ok && normalizeOpenAIResponseJSONSchema(child) {
				modified = true
			}
		}
	}
	return modified
}

func ensureOpenAIResponsesImageGenerationTool(reqBody map[string]any) bool {
	if len(reqBody) == 0 {
		return false
	}
	if isCodexSparkModel(firstNonEmptyString(reqBody["model"])) {
		return false
	}
	if hasCodexImageGenerationFunctionTool(reqBody) {
		return false
	}
	if hasOpenAIImageGenerationTool(reqBody) {
		return false
	}

	tool := map[string]any{
		"type":          "image_generation",
		"output_format": "png",
	}

	rawTools, ok := reqBody["tools"]
	if !ok || rawTools == nil {
		reqBody["tools"] = []any{tool}
		return true
	}

	tools, ok := rawTools.([]any)
	if !ok {
		reqBody["tools"] = []any{tool}
		return true
	}
	reqBody["tools"] = append(tools, tool)
	return true
}

func ensureOpenAIResponsesImageGenerationToolChoiceAuto(reqBody map[string]any) bool {
	if len(reqBody) == 0 || hasCodexImageGenerationFunctionTool(reqBody) || !hasOpenAIImageGenerationTool(reqBody) {
		return false
	}
	if isCodexSparkModel(firstNonEmptyString(reqBody["model"])) {
		return false
	}
	if _, ok := reqBody["tool_choice"]; ok {
		return false
	}
	reqBody["tool_choice"] = "auto"
	return true
}

func applyCodexImageGenerationBridgeInstructions(reqBody map[string]any) bool {
	if len(reqBody) == 0 || hasCodexImageGenerationFunctionTool(reqBody) || !hasOpenAIImageGenerationTool(reqBody) {
		return false
	}
	if isCodexSparkModel(firstNonEmptyString(reqBody["model"])) {
		return false
	}

	existing, _ := reqBody["instructions"].(string)
	if strings.Contains(existing, codexImageGenerationBridgeMarker) {
		return false
	}

	existing = strings.TrimRight(existing, " \t\r\n")
	if strings.TrimSpace(existing) == "" {
		reqBody["instructions"] = codexImageGenerationBridgeText
		return true
	}

	reqBody["instructions"] = existing + "\n\n" + codexImageGenerationBridgeText
	return true
}

func applyCodexSparkImageUnsupportedInstructions(reqBody map[string]any) bool {
	if len(reqBody) == 0 {
		return false
	}
	existing, _ := reqBody["instructions"].(string)
	if strings.Contains(existing, codexSparkImageUnsupportedMarker) {
		return false
	}
	existing = strings.TrimRight(existing, " \t\r\n")
	if strings.TrimSpace(existing) == "" {
		reqBody["instructions"] = codexSparkImageUnsupportedText
		return true
	}
	reqBody["instructions"] = existing + "\n\n" + codexSparkImageUnsupportedText
	return true
}

func validateOpenAIResponsesImageModel(reqBody map[string]any, model string) error {
	if !hasOpenAIImageGenerationTool(reqBody) {
		return nil
	}
	model = strings.TrimSpace(model)
	if !isOpenAIImageGenerationModel(model) {
		return nil
	}
	return fmt.Errorf("/v1/responses image_generation requests require a Responses-capable text model; image-only model %q is not allowed", model)
}

func normalizeOpenAIResponsesImageOnlyModel(reqBody map[string]any) bool {
	if len(reqBody) == 0 {
		return false
	}
	imageModel := strings.TrimSpace(firstNonEmptyString(reqBody["model"]))
	if !isOpenAIImageGenerationModel(imageModel) {
		return false
	}

	modified := false
	tools, _ := reqBody["tools"].([]any)
	imageToolIndex := -1
	for i, rawTool := range tools {
		toolMap, ok := rawTool.(map[string]any)
		if !ok {
			continue
		}
		if strings.TrimSpace(firstNonEmptyString(toolMap["type"])) == "image_generation" {
			imageToolIndex = i
			break
		}
	}
	if imageToolIndex < 0 {
		tools = append(tools, map[string]any{
			"type":  "image_generation",
			"model": imageModel,
		})
		imageToolIndex = len(tools) - 1
		reqBody["tools"] = tools
		modified = true
	}

	if toolMap, ok := tools[imageToolIndex].(map[string]any); ok {
		if strings.TrimSpace(firstNonEmptyString(toolMap["model"])) == "" {
			toolMap["model"] = imageModel
			modified = true
		}
		for _, key := range []string{
			"size",
			"quality",
			"background",
			"output_format",
			"output_compression",
			"moderation",
			"style",
			"partial_images",
		} {
			if value, exists := reqBody[key]; exists && value != nil {
				if _, toolHas := toolMap[key]; !toolHas {
					toolMap[key] = value
				}
				delete(reqBody, key)
				modified = true
			}
		}
	}

	if prompt := strings.TrimSpace(firstNonEmptyString(reqBody["prompt"])); prompt != "" {
		if _, hasInput := reqBody["input"]; !hasInput {
			reqBody["input"] = prompt
		}
		delete(reqBody, "prompt")
		modified = true
	}

	if _, ok := reqBody["tool_choice"]; !ok {
		reqBody["tool_choice"] = map[string]any{"type": "image_generation"}
		modified = true
	}
	mainModel := openAIImagesResponsesMainModelValue()
	if imageModel != mainModel {
		modified = true
	}
	reqBody["model"] = mainModel
	return modified
}

func normalizeOpenAIModelForUpstream(account *Account, model string) string {
	if account == nil || account.UsesOpenAICodexProtocol() {
		if openai.GPT63ModelID(model) != "" {
			return NormalizeOpenAICompatRequestedModel(model)
		}
		return normalizeCodexModel(model)
	}
	model = strings.TrimSpace(model)
	if account.Platform == PlatformDeepseek {
		// DeepSeek 走 OpenAI 兼容入口，不经 Anthropic 入站的 [1m] 后缀归一
		// （parseGatewayRequestCurrentBody 仅处理 PlatformAnthropic 协议）。
		// 官方 Claude Code 接入要求 ANTHROPIC_MODEL=deepseek-flash[1m] 写法，
		// 出站前剥离泄漏的客户端上下文后缀，转发规范名给上游。
		return normalizeClaudeCodeLongContextModel(model)
	}
	return model
}

func SupportsVerbosity(model string) bool {
	if !strings.HasPrefix(model, "gpt-") {
		return true
	}

	var major, minor int
	n, _ := fmt.Sscanf(model, "gpt-%d.%d", &major, &minor)

	if major > 5 {
		return true
	}
	if major < 5 {
		return false
	}

	// gpt-5
	if n == 1 {
		return true
	}

	return minor >= 3
}

func getNormalizedCodexModel(modelID string) string {
	key := codexModelLookupKey(modelID)
	if key == "" {
		return ""
	}
	if mapped, ok := codexModelMap[key]; ok {
		return mapped
	}
	return ""
}

// extractTextFromContent extracts plain text from a content value that is either
// a Go string or a []any of text-like content-part maps.
func extractTextFromContent(content any) string {
	switch v := content.(type) {
	case string:
		return v
	case []any:
		var parts []string
		for _, part := range v {
			m, ok := part.(map[string]any)
			if !ok {
				continue
			}
			switch t, _ := m["type"].(string); t {
			case "text", "input_text", "output_text":
				if text, ok := m["text"].(string); ok {
					parts = append(parts, text)
				}
			}
		}
		return strings.Join(parts, "")
	default:
		return ""
	}
}

// extractSystemMessagesFromInput scans input for role=="system" and mirrors
// their text into reqBody["instructions"]. By default it maps those items to
// developer so Responses JSON mode can still see JSON instructions in input.
// When omitPromoted is true, text-only items are removed after their content is
// losslessly promoted; mixed or malformed content is retained as developer.
func extractSystemMessagesFromInput(reqBody map[string]any, omitPromoted bool) bool {
	input, ok := reqBody["input"].([]any)
	if !ok || len(input) == 0 {
		return false
	}

	var systemTexts []string
	filteredInput := make([]any, 0, len(input))
	modified := false
	for _, item := range input {
		m, ok := item.(map[string]any)
		if !ok || m["role"] != "system" {
			filteredInput = append(filteredInput, item)
			continue
		}

		if omitPromoted {
			if losslessText, lossless := extractLosslessTextFromContent(m["content"]); lossless {
				if losslessText != "" {
					systemTexts = append(systemTexts, losslessText)
				}
				modified = true
				continue
			}
		}

		if text := extractTextFromContent(m["content"]); text != "" {
			systemTexts = append(systemTexts, text)
		}
		m["role"] = "developer"
		filteredInput = append(filteredInput, item)
		modified = true
	}
	if omitPromoted && len(filteredInput) != len(input) {
		reqBody["input"] = filteredInput
	}

	if len(systemTexts) == 0 {
		return modified
	}

	extracted := strings.Join(systemTexts, "\n\n")
	if existing, ok := reqBody["instructions"].(string); ok && strings.TrimSpace(existing) != "" {
		reqBody["instructions"] = extracted + "\n\n" + existing
	} else {
		reqBody["instructions"] = extracted
	}
	return true
}

// extractLosslessTextFromContent returns text only when the entire content can
// be represented by an instructions string without dropping non-text parts.
func extractLosslessTextFromContent(content any) (string, bool) {
	switch v := content.(type) {
	case string:
		return v, true
	case []any:
		var b strings.Builder
		for _, part := range v {
			m, ok := part.(map[string]any)
			if !ok {
				return "", false
			}
			typeName, ok := m["type"].(string)
			if !ok || (typeName != "text" && typeName != "input_text" && typeName != "output_text") {
				return "", false
			}
			text, ok := m["text"].(string)
			if !ok {
				return "", false
			}
			_, _ = b.WriteString(text)
		}
		return b.String(), true
	default:
		return "", false
	}
}

func extractPromptLikeInstructionsFromInput(reqBody map[string]any) string {
	input, ok := reqBody["input"].([]any)
	if !ok || len(input) == 0 {
		return ""
	}
	var texts []string
	for _, item := range input {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		role, _ := m["role"].(string)
		switch role {
		case "developer", "system":
			if text := strings.TrimSpace(extractTextFromContent(m["content"])); text != "" {
				texts = append(texts, text)
			}
		}
	}
	return strings.Join(texts, "\n\n")
}

// defaultCodexSynthInstructions 返回合成路径在 instructions 为空时应填入的默认提示词。
//
// 按 model 选择真实 Codex CLI 的 base instructions，使合成请求在提示词层面贴近真实 Codex 行为；
// 若内嵌 prompt 意外为空，回退到最小占位符以保证字段非空。
func defaultCodexSynthInstructions(model string) string {
	if instructions := strings.TrimSpace(openai.CodexBaseInstructionsForModel(model)); instructions != "" {
		return instructions
	}
	return "You are a helpful coding assistant."
}

// ensureCodexReasoningInclude 在请求带 reasoning 时补齐 include:["reasoning.encrypted_content"]。
//
// 真实 Codex 在 reasoning 存在时总会请求加密推理内容（ChatGPT/store=false 场景下用于上下文回放）。
// 该函数为加法式、幂等：仅在 include 缺失或未包含该项时追加；对非数组的异常 include 不做破坏性改写。
func ensureCodexReasoningInclude(reqBody map[string]any) bool {
	reasoning, ok := reqBody["reasoning"].(map[string]any)
	if !ok || len(reasoning) == 0 {
		return false
	}
	const encrypted = "reasoning.encrypted_content"
	switch existing := reqBody["include"].(type) {
	case nil:
		reqBody["include"] = []any{encrypted}
		return true
	case []any:
		for _, v := range existing {
			if s, ok := v.(string); ok && s == encrypted {
				return false
			}
		}
		reqBody["include"] = append(existing, encrypted)
		return true
	default:
		// include 为非预期类型时保持原样，避免破坏调用方意图。
		return false
	}
}

// applyCodexClientMetadata 在请求体补齐 client_metadata["x-codex-installation-id"]，
// 取值为账号真实的 openai_device_id（最新 Codex 在请求体携带的安装标识）。
//
// 加法式、幂等：仅在账号存在 device_id 且该键缺失时注入，绝不覆盖既有 client_metadata
// （如 turn metadata），也不伪造——无 device_id 时不写入。
func applyCodexClientMetadata(reqBody map[string]any, account *Account) bool {
	if account == nil {
		return false
	}
	deviceID := strings.TrimSpace(account.GetOpenAIDeviceID())
	if deviceID == "" {
		return false
	}
	const key = "x-codex-installation-id"
	switch existing := reqBody["client_metadata"].(type) {
	case map[string]any:
		if v, ok := existing[key].(string); ok && strings.TrimSpace(v) != "" {
			return false
		}
		existing[key] = deviceID
		reqBody["client_metadata"] = existing
		return true
	case map[string]string:
		if strings.TrimSpace(existing[key]) != "" {
			return false
		}
		next := make(map[string]any, len(existing)+1)
		for k, v := range existing {
			next[k] = v
		}
		next[key] = deviceID
		reqBody["client_metadata"] = next
		return true
	case nil:
		reqBody["client_metadata"] = map[string]any{key: deviceID}
		return true
	default:
		return false
	}
}

// applyInstructions 处理 instructions 字段：仅在 instructions 为空时填充默认值。
func applyInstructions(reqBody map[string]any, isCodexCLI bool) bool {
	if !isInstructionsEmpty(reqBody) {
		return false
	}
	model, _ := reqBody["model"].(string)
	reqBody["instructions"] = defaultCodexSynthInstructions(model)
	return true
}

// isInstructionsEmpty 检查 instructions 字段是否为空
// 处理以下情况：字段不存在、nil、空字符串、纯空白字符串
func isInstructionsEmpty(reqBody map[string]any) bool {
	val, exists := reqBody["instructions"]
	if !exists {
		return true
	}
	if val == nil {
		return true
	}
	str, ok := val.(string)
	if !ok {
		return true
	}
	return strings.TrimSpace(str) == ""
}

type codexInputFilterOptions struct {
	PreserveReferences bool
	PreserveCallIDs    bool
}

// filterCodexInput 按需过滤 item_reference 与 id。
// preserveReferences 为 true 时保持引用与 id，以满足续链请求对上下文的依赖。
func filterCodexInput(input []any, preserveReferences bool) []any {
	return filterCodexInputWithOptions(input, codexInputFilterOptions{
		PreserveReferences: preserveReferences,
	})
}

func normalizeCodexFilterCallID(itemType, id string, preserve bool) string {
	if preserve && len(id) <= codexCallIDMaxLength {
		return id
	}
	return normalizeCodexCallIDForItemType(itemType, id)
}

func codexItemReferenceIDMappings(input []any, preserveCallIDs bool) map[string]string {
	mappings := make(map[string]string)
	ambiguous := make(map[string]struct{})
	for _, rawItem := range input {
		item, ok := rawItem.(map[string]any)
		if !ok {
			continue
		}
		itemType := strings.TrimSpace(firstNonEmptyString(item["type"]))
		if !isCodexToolCallItemType(itemType) {
			continue
		}
		rawCallID := strings.TrimSpace(firstNonEmptyString(item["call_id"]))
		if rawCallID == "" {
			continue
		}
		normalized := normalizeCodexFilterCallID(itemType, rawCallID, preserveCallIDs)
		if existing, exists := mappings[rawCallID]; exists && existing != normalized {
			delete(mappings, rawCallID)
			ambiguous[rawCallID] = struct{}{}
			continue
		}
		if _, conflict := ambiguous[rawCallID]; !conflict {
			mappings[rawCallID] = normalized
		}
	}
	return mappings
}

func codexInputItemIDs(input []any) map[string]struct{} {
	itemIDs := make(map[string]struct{})
	for _, rawItem := range input {
		item, ok := rawItem.(map[string]any)
		if !ok || strings.TrimSpace(firstNonEmptyString(item["type"])) == "item_reference" {
			continue
		}
		itemType := strings.TrimSpace(firstNonEmptyString(item["type"]))
		id := strings.TrimSpace(firstNonEmptyString(item["id"]))
		if id != "" && !shouldStripOpenAIResponsesInputItemID(itemType, id) {
			itemIDs[id] = struct{}{}
		}
	}
	return itemIDs
}

func codexInputCallIDs(input []any) map[string]struct{} {
	callIDs := make(map[string]struct{})
	for _, rawItem := range input {
		item, ok := rawItem.(map[string]any)
		if !ok || !isCodexToolCallItemType(strings.TrimSpace(firstNonEmptyString(item["type"]))) {
			continue
		}
		if callID := strings.TrimSpace(firstNonEmptyString(item["call_id"])); callID != "" {
			callIDs[callID] = struct{}{}
		}
	}
	return callIDs
}

// Only compact UUID-shaped declaration IDs; other provider IDs are opaque.
func normalizeCodexAdditionalToolsID(id string) string {
	if len(id) != 39 || !strings.HasPrefix(id, "at_") ||
		id[11] != '-' || id[16] != '-' || id[21] != '-' || id[26] != '-' {
		return id
	}
	compactUUID := strings.ReplaceAll(id[3:], "-", "")
	if len(compactUUID) != 32 {
		return id
	}
	if _, err := hex.DecodeString(compactUUID); err != nil {
		return id
	}
	return "at_" + compactUUID
}

func codexAdditionalToolsIDMappings(input []any) map[string]string {
	mappings := make(map[string]string)
	for _, rawItem := range input {
		item, ok := rawItem.(map[string]any)
		if !ok || item["type"] != "additional_tools" {
			continue
		}
		if id, ok := item["id"].(string); ok {
			if normalizedID := normalizeCodexAdditionalToolsID(id); normalizedID != id {
				mappings[id] = normalizedID
			}
		}
	}
	return mappings
}

// The passthrough/WebSocket compatibility path must not decode and re-encode
// whole requests. Patch only declaration IDs and references to those declarations.
func normalizeCodexAdditionalToolsIDsBody(body []byte) ([]byte, bool, error) {
	input := parseRawJSONView(body).Get("input")
	if !input.IsArray() {
		return body, false, nil
	}
	mappings := make(map[string]string)
	input.ForEach(func(_, item gjson.Result) bool {
		if id := item.Get("id"); item.Get("type").String() == "additional_tools" && id.Type == gjson.String {
			if normalizedID := normalizeCodexAdditionalToolsID(id.Str); normalizedID != id.Str {
				mappings[id.Str] = normalizedID
			}
		}
		return true
	})
	if len(mappings) == 0 {
		return body, false, nil
	}
	items := make([]string, 0)
	var patchErr error
	input.ForEach(func(_, item gjson.Result) bool {
		raw := item.Raw
		if typ := item.Get("type").String(); typ == "additional_tools" || typ == "item_reference" {
			if id := item.Get("id"); id.Type == gjson.String {
				if normalizedID, mapped := mappings[id.Str]; mapped {
					raw, patchErr = sjson.Set(raw, "id", normalizedID)
					if patchErr != nil {
						return false
					}
				}
			}
		}
		items = append(items, raw)
		return true
	})
	if patchErr != nil {
		return body, false, fmt.Errorf("normalize additional_tools ID: %w", patchErr)
	}
	return replaceOpenAIRawInput(body, input, items), true, nil
}

func filterCodexInputWithOptions(input []any, opts codexInputFilterOptions) []any {
	filtered := make([]any, 0, len(input))
	referenceIDMappings := codexItemReferenceIDMappings(input, opts.PreserveCallIDs)
	additionalToolsIDMappings := codexAdditionalToolsIDMappings(input)
	inputItemIDs := codexInputItemIDs(input)
	inputCallIDs := codexInputCallIDs(input)
	for _, item := range input {
		m, ok := item.(map[string]any)
		if !ok {
			filtered = append(filtered, item)
			continue
		}
		typ, _ := m["type"].(string)

		// chatgpt.com codex (OAuth path) runs with store=false (forced by
		// applyCodexOAuthTransform). Replaying a reasoning item with its rs_*
		// id but no encrypted_content 404s upstream ("Item with id 'rs_...'
		// not found") — the 404 is triggered by the id lookup, not by the
		// reasoning item itself. So strip the id (always, independent of
		// PreserveReferences) yet keep the item: under store=false
		// encrypted_content is the official channel for carrying reasoning
		// context across turns, and dropping the whole item silently degrades
		// multi-turn agent reasoning. Preserve encrypted_content/content/
		// summary and every other field verbatim. Upstream additionally
		// requires a summary field — a missing one is rejected with 400
		// "Missing required parameter 'input[N].summary'" — so backfill an
		// empty array when it is absent. Contracts verified end-to-end against
		// chatgpt.com codex (gpt-5.5); see issue #1957.
		// compaction_summary items (cmp_*) are the other encrypted_content
		// carrier. Verified against the live backend: they require
		// encrypted_content (a missing one is rejected with 400), and with it
		// present the cmp_* id does not 404 whether kept or stripped. Being
		// neither reasoning nor tool calls, they flow through the generic path
		// below (id stripped when !PreserveReferences, encrypted_content
		// preserved either way), which is safe and needs no special-casing.
		if typ == "reasoning" {
			newItem := make(map[string]any, len(m))
			for key, value := range m {
				if key == "id" || key == "call_id" {
					// rs_* id replayed under store=false 404s; strip it.
					continue
				}
				newItem[key] = value
			}
			if summary, ok := newItem["summary"]; !ok || summary == nil {
				// Upstream requires a summary field; an empty array satisfies it.
				newItem["summary"] = []any{}
			}
			filtered = append(filtered, newItem)
			continue
		}

		// 仅修正真正的 tool/function call 标识，避免误改普通 message/reasoning id；
		// 若 item_reference 指向 legacy call_* 标识，则仅修正该引用本身。
		fixCallIDPrefix := func(id string) string {
			return normalizeCodexFilterCallID(typ, id, opts.PreserveCallIDs)
		}

		if typ == "item_reference" {
			if !opts.PreserveReferences {
				continue
			}
			newItem := make(map[string]any, len(m))
			for key, value := range m {
				newItem[key] = value
			}
			if id, ok := newItem["id"].(string); ok {
				if normalizedID, mapped := additionalToolsIDMappings[id]; mapped {
					newItem["id"] = normalizedID
				}
			}
			if id, ok := newItem["id"].(string); ok && strings.HasPrefix(strings.TrimSpace(id), "call_") {
				trimmedID := strings.TrimSpace(id)
				_, referencesExistingItem := inputItemIDs[trimmedID]
				if !referencesExistingItem {
					if normalizedID, mapped := referenceIDMappings[trimmedID]; mapped {
						newItem["id"] = normalizedID
					} else if _, hasSameTurnCall := inputCallIDs[trimmedID]; !hasSameTurnCall {
						// A bare call_* reference is a legacy function-call identifier.
						// Normalize it even when its call item lives in an earlier turn.
						newItem["id"] = normalizeCodexCallID(trimmedID)
					}
				}
			}
			filtered = append(filtered, newItem)
			continue
		}

		newItem := m
		copied := false
		// 仅在需要修改字段时创建副本，避免直接改写原始输入。
		ensureCopy := func() {
			if copied {
				return
			}
			newItem = make(map[string]any, len(m))
			for key, value := range m {
				newItem[key] = value
			}
			copied = true
		}

		if isCodexToolCallItemType(typ) {
			if !isCodexExternalMessageOutputMap(m, typ) {
				callID, ok := m["call_id"].(string)
				if !ok || strings.TrimSpace(callID) == "" {
					if id, ok := m["id"].(string); ok && strings.TrimSpace(id) != "" {
						callID = id
						ensureCopy()
						newItem["call_id"] = callID
					}
				}

				if callID != "" {
					fixedCallID := fixCallIDPrefix(callID)
					if fixedCallID != callID {
						ensureCopy()
						newItem["call_id"] = fixedCallID
					}
				}
			}
		}

		if !isCodexToolCallItemType(typ) {
			ensureCopy()
			delete(newItem, "call_id")
		}

		if codexInputItemRequiresName(typ) {
			if strings.TrimSpace(firstNonEmptyString(m["name"])) == "" {
				name := firstNonEmptyString(m["tool_name"])
				if name == "" {
					if function, ok := m["function"].(map[string]any); ok {
						name = firstNonEmptyString(function["name"])
					}
				}
				if name == "" {
					name = "tool"
				}
				ensureCopy()
				newItem["name"] = name
			}
		}

		// additional_tools IDs identify declarations carried in this request,
		// not stored history. Removing them can change native tool discovery
		// into ordinary function calls even with store=false.
		if typ == "additional_tools" {
			if id, ok := m["id"].(string); ok {
				if normalizedID, mapped := additionalToolsIDMappings[id]; mapped {
					ensureCopy()
					newItem["id"] = normalizedID
				}
			}
		} else if !opts.PreserveReferences {
			ensureCopy()
			delete(newItem, "id")
		} else if id, ok := m["id"].(string); ok && shouldStripOpenAIResponsesInputItemID(typ, id) {
			ensureCopy()
			delete(newItem, "id")
		}

		filtered = append(filtered, newItem)
	}
	return filtered
}

// isCodexExternalMessageOutputMap 识别 Codex ExternalMessage 形态的 standalone
// function_call_output（无 call_id 或空白 call_id，且带有非空字符串 name）。
// 这类项不是工具调用回执，不能把其 id 提升为 call_id，否则 OAuth 路径的孤儿清理会把它静默丢弃，
// WSv2 路径也会因伪造出无对应 function_call 的 call_id 触发上游 400。
func isCodexExternalMessageOutputMap(item map[string]any, typ string) bool {
	if !strings.EqualFold(strings.TrimSpace(typ), "function_call_output") {
		return false
	}
	if callIDVal, exists := item["call_id"]; exists {
		callID, ok := callIDVal.(string)
		if !ok || strings.TrimSpace(callID) != "" {
			return false
		}
	}
	name, ok := item["name"].(string)
	return ok && strings.TrimSpace(name) != ""
}

func isCodexToolCallItemType(typ string) bool {
	switch typ {
	case "function_call",
		"tool_call",
		"local_shell_call",
		"tool_search_call",
		"custom_tool_call",
		"mcp_tool_call",
		"function_call_output",
		"mcp_tool_call_output",
		"custom_tool_call_output",
		"tool_search_output":
		return true
	default:
		return false
	}
}

// isCodexToolCallInputType 仅匹配 call-input 类型（不含 output），这些类型的
// id 必须以 "fc" 开头，上游会校验 "Expected an ID that begins with 'fc'."。
func isCodexToolCallInputType(typ string) bool {
	switch typ {
	case "function_call",
		"tool_call",
		"local_shell_call",
		"tool_search_call",
		"custom_tool_call",
		"mcp_tool_call":
		return true
	default:
		return false
	}
}

func codexInputItemRequiresName(typ string) bool {
	switch strings.TrimSpace(typ) {
	case "function_call", "custom_tool_call", "mcp_tool_call":
		return true
	default:
		return false
	}
}

func normalizeCodexTools(reqBody map[string]any) bool {
	rawTools, ok := reqBody["tools"]
	if !ok || rawTools == nil {
		return false
	}
	tools, ok := rawTools.([]any)
	if !ok {
		return false
	}

	modified := false
	validTools := make([]any, 0, len(tools))

	for _, tool := range tools {
		toolMap, ok := tool.(map[string]any)
		if !ok {
			// Keep unknown structure as-is to avoid breaking upstream behavior.
			validTools = append(validTools, tool)
			continue
		}

		toolType, _ := toolMap["type"].(string)
		toolType = strings.TrimSpace(toolType)
		if toolType != "function" {
			validTools = append(validTools, toolMap)
			continue
		}

		// OpenAI Responses-style tools use top-level name/parameters.
		if name, ok := toolMap["name"].(string); ok && strings.TrimSpace(name) != "" {
			validTools = append(validTools, toolMap)
			continue
		}

		// ChatCompletions-style tools use {type:"function", function:{...}}.
		functionValue, hasFunction := toolMap["function"]
		function, ok := functionValue.(map[string]any)
		if !hasFunction || functionValue == nil || !ok || function == nil {
			// Drop invalid function tools.
			modified = true
			continue
		}

		if _, ok := toolMap["name"]; !ok {
			if name, ok := function["name"].(string); ok && strings.TrimSpace(name) != "" {
				toolMap["name"] = name
				modified = true
			}
		}
		if _, ok := toolMap["description"]; !ok {
			if desc, ok := function["description"].(string); ok && strings.TrimSpace(desc) != "" {
				toolMap["description"] = desc
				modified = true
			}
		}
		if _, ok := toolMap["parameters"]; !ok {
			if params, ok := function["parameters"]; ok {
				toolMap["parameters"] = params
				modified = true
			}
		}
		if _, ok := toolMap["strict"]; !ok {
			if strict, ok := function["strict"]; ok {
				toolMap["strict"] = strict
				modified = true
			}
		}

		validTools = append(validTools, toolMap)
	}

	if modified {
		reqBody["tools"] = validTools
	}

	return modified
}

type codexOAuthRawFastPathInput struct {
	Body                     []byte
	BodyValidated            bool
	PreParsedTopFields       []codexRawTopField
	Patches                  []openAIRequestPatch
	TransformOpts            codexOAuthTransformOptions
	Account                  *Account
	IdentitySource           *Account
	APIKeyID                 int64
	ClientSessionID          string
	FingerprintIDs           *codexFingerprintIDs
	DeletePreviousResponseID bool
	StripReasoningContent    bool
}

type codexOAuthRawFastPathOutput struct {
	Handled              bool
	Body                 []byte
	Result               codexTransformResult
	ClientPromptCacheKey string
	FinalPromptCacheKey  string
	Model                string
	ReasoningEffort      string
	ReasoningEffortTop   string
	HasInstructions      bool
	InstructionsRaw      string
	InstructionsEmpty    bool
	HasPreviousResponse  bool
	OrphanCleanupDone    bool
}

type codexRawTopField struct {
	key     string
	rawVal  []byte
	deleted bool
}

type codexRawInputItem struct {
	rawStart              int
	rawEnd                int
	patchedRaw            []byte
	omitStart             int
	omitEnd               int
	dropped               bool
	isObj                 bool
	typ                   string
	id                    string
	hasID                 bool
	idIsString            bool
	callID                string
	hasCallID             bool
	callIDIsString        bool
	name                  string
	nameIsString          bool
	hasSummary            bool
	summaryIsNull         bool
	hasNonEmptyContentArr bool
	postCallID            string
	postID                string
}

// applyCodexOAuthTransformRawFastPath executes the standard Codex OAuth
// request transform, client/account/fingerprint metadata updates, and orphan
// tool-output cleanup directly over raw JSON slices so untouched multi-MB
// input items are copied verbatim without full map unmarshal/remarshal.
// Any unusual shape or edge case returns Handled=false with zero side effects
// so Forward cleanly falls back to the full map-based path.
func applyCodexOAuthTransformRawFastPath(in codexOAuthRawFastPathInput) (codexOAuthRawFastPathOutput, error) {
	var out codexOAuthRawFastPathOutput
	body := in.Body
	if len(body) == 0 || in.TransformOpts.IsCompact || in.TransformOpts.SkipDefaultInstructions || in.TransformOpts.PreserveToolCallIDs {
		return out, nil
	}
	if !in.BodyValidated && !gjson.ValidBytes(body) {
		return out, nil
	}

	// Only accept the standard pre-543 scalar patches; anything else falls back.
	for _, p := range in.Patches {
		if p.delete {
			return out, nil
		}
		switch p.path {
		case "model", "instructions", "reasoning.effort":
			if _, ok := p.value.(string); !ok {
				return out, nil
			}
		default:
			return out, nil
		}
	}

	var fields []codexRawTopField
	var indexByKey map[string]int
	if len(in.PreParsedTopFields) > 0 {
		fields = make([]codexRawTopField, len(in.PreParsedTopFields), len(in.PreParsedTopFields)+4)
		copy(fields, in.PreParsedTopFields)
		indexByKey = make(map[string]int, len(fields)+4)
		for i := range fields {
			indexByKey[fields[i].key] = i
		}
	} else {
		fields = make([]codexRawTopField, 0, 20)
		indexByKey = make(map[string]int, 20)
		duplicateTopKey := false
		swarOK := walkOpenAIJSONObjectFieldsSWAR(body, func(key string, valStart, valEnd int) bool {
			if _, exists := indexByKey[key]; exists {
				duplicateTopKey = true
				return false
			}
			indexByKey[key] = len(fields)
			fields = append(fields, codexRawTopField{
				key:    key,
				rawVal: body[valStart:valEnd],
			})
			return true
		})
		if !swarOK || duplicateTopKey {
			return out, nil
		}
	}

	getField := func(key string) ([]byte, bool) {
		idx, ok := indexByKey[key]
		if !ok || fields[idx].deleted {
			return nil, false
		}
		return fields[idx].rawVal, true
	}
	setField := func(key string, rawVal []byte) {
		if idx, ok := indexByKey[key]; ok {
			fields[idx].rawVal = rawVal
			fields[idx].deleted = false
			return
		}
		indexByKey[key] = len(fields)
		fields = append(fields, codexRawTopField{key: key, rawVal: rawVal})
	}
	deleteField := func(key string) bool {
		idx, ok := indexByKey[key]
		if !ok || fields[idx].deleted {
			return false
		}
		fields[idx].deleted = true
		return true
	}

	// Reject legacy/rare top-level fields cleanly before doing any work.
	for _, legacyKey := range []string{"prompt", "commands", "functions", "function_call"} {
		if _, exists := getField(legacyKey); exists {
			return out, nil
		}
	}
	if typeRaw, exists := getField("type"); exists {
		if s, ok := decodeOpenAIJSONStringSpan(typeRaw); ok && strings.EqualFold(strings.TrimSpace(s), "session.update") {
			return out, nil
		}
	}

	// Apply pre-543 patches (model, instructions, reasoning.effort) in memory.
	for _, p := range in.Patches {
		strVal, ok := p.value.(string)
		if !ok {
			return out, nil
		}
		switch p.path {
		case "model", "instructions":
			encoded, err := marshalOpenAIUpstreamJSON(strVal)
			if err != nil {
				return out, nil
			}
			setField(p.path, encoded)
		case "reasoning.effort":
			reasoningRaw, exists := getField("reasoning")
			if !exists || len(reasoningRaw) == 0 || reasoningRaw[0] != '{' {
				return out, nil
			}
			updated, err := sjson.SetBytes(reasoningRaw, "effort", strVal)
			if err != nil {
				return out, nil
			}
			setField("reasoning", updated)
		}
	}

	// Model check & spark fallback.
	modelStr := ""
	if modelRaw, exists := getField("model"); exists {
		if s, ok := decodeOpenAIJSONStringSpan(modelRaw); ok {
			modelStr = s
		}
	}
	normalizedModel := strings.TrimSpace(modelStr)
	if isCodexSparkModel(normalizedModel) {
		return out, nil
	}

	// Validate top-level tools: fall back if legacy ChatCompletions function tool
	// needs flattening or if any tool uses the reserved "python" name.
	topToolsHasAny := false
	topToolsHasWebSearch := false
	if toolsRaw, exists := getField("tools"); exists && len(toolsRaw) > 0 && toolsRaw[0] == '[' {
		toolsRes := gjson.Result{Type: gjson.JSON, Raw: openAIWSPayloadStringView(toolsRaw)}
		needsFallback := false
		var checkTools func(gjson.Result)
		checkTools = func(arr gjson.Result) {
			if !arr.IsArray() {
				return
			}
			arr.ForEach(func(_, item gjson.Result) bool {
				topToolsHasAny = true
				if !item.IsObject() {
					return true
				}
				tType := strings.TrimSpace(item.Get("type").String())
				if isOpenAIWebSearchToolType(tType) {
					topToolsHasWebSearch = true
				}
				switch strings.ToLower(tType) {
				case "function":
					nameVal := item.Get("name")
					if nameVal.Type != gjson.String || strings.TrimSpace(nameVal.Str) == "" {
						needsFallback = true
						return false
					}
					if strings.EqualFold(strings.TrimSpace(nameVal.Str), codexReservedPythonToolName) {
						needsFallback = true
						return false
					}
					if fn := item.Get("function"); fn.IsObject() {
						if fnName := fn.Get("name"); fnName.Type == gjson.String && strings.EqualFold(strings.TrimSpace(fnName.Str), codexReservedPythonToolName) {
							needsFallback = true
							return false
						}
					}
				case "namespace":
					checkTools(item.Get("tools"))
					if needsFallback {
						return false
					}
				}
				return true
			})
		}
		checkTools(toolsRes)
		if needsFallback {
			return out, nil
		}
	}

	// Validate tool_choice: strings and null/absent are no-ops for normalizeCodexToolChoice.
	hasToolChoiceSignal := false
	if tcRaw, exists := getField("tool_choice"); exists && len(tcRaw) > 0 && !bytes.Equal(tcRaw, []byte("null")) {
		switch tcRaw[0] {
		case '"':
			if s, ok := decodeOpenAIJSONStringSpan(tcRaw); ok && strings.TrimSpace(s) != "" {
				hasToolChoiceSignal = true
			}
		case '{':
			tcRes := parseRawJSONView(tcRaw)
			if gjsonObjectHasMembers(tcRes) {
				hasToolChoiceSignal = true
			}
			choiceType := strings.TrimSpace(tcRes.Get("type").String())
			if choiceType != "" && choiceType != "allowed_tools" {
				return out, nil
			}
			if strings.EqualFold(choiceType, "allowed_tools") {
				if containsASCIIFold(tcRaw, []byte(codexReservedPythonToolName)) {
					return out, nil
				}
			}
		}
	}

	hasPrevRespID := false
	if prevRaw, exists := getField("previous_response_id"); exists {
		if s, ok := decodeOpenAIJSONStringSpan(prevRaw); ok && strings.TrimSpace(s) != "" {
			hasPrevRespID = true
		}
	}

	needsToolContinuation := hasPrevRespID || topToolsHasAny || hasToolChoiceSignal

	// Inspect input array in a single SWAR pass.
	inputRaw, hasInput := getField("input")
	var items []codexRawInputItem
	hasWebSearchCall := false
	additionalToolsHasWebSearch := false
	if hasInput {
		if len(inputRaw) == 0 || inputRaw[0] != '[' {
			// String or non-array input: fall back to full map transform.
			return out, nil
		}
		items = make([]codexRawInputItem, 0, 64)
		fallback := false
		arrayOK := walkOpenAIJSONArrayItemsSWAR(inputRaw, func(itemStart, itemEnd int) bool {
			itemBytes := inputRaw[itemStart:itemEnd]
			if len(itemBytes) == 0 || itemBytes[0] != '{' {
				items = append(items, codexRawInputItem{
					rawStart: itemStart,
					rawEnd:   itemEnd,
				})
				return true
			}
			rec := codexRawInputItem{
				rawStart: itemStart,
				rawEnd:   itemEnd,
				isObj:    true,
			}
			var seenKeys [16]string
			seenKeyCount := 0
			var extraKeys map[string]struct{}
			var roleStr string
			var contentStart, contentEnd int
			var hasContent bool
			var toolsStart, toolsEnd int
			var hasItemTools bool

			var idKeyStart, idValEnd int
			var idMemberIdx int
			objOK := walkOpenAIJSONObjectFieldsSWAR(itemBytes, func(key string, valStart, valEnd int) bool {
				memberIdx := seenKeyCount
				// Track duplicate keys without heap allocation for typical small items.
				if seenKeyCount < len(seenKeys) {
					for j := 0; j < seenKeyCount; j++ {
						if seenKeys[j] == key {
							fallback = true
							return false
						}
					}
					seenKeys[seenKeyCount] = key
					seenKeyCount++
				} else {
					if extraKeys == nil {
						extraKeys = make(map[string]struct{}, 24)
						for j := 0; j < len(seenKeys); j++ {
							extraKeys[seenKeys[j]] = struct{}{}
						}
					}
					if _, dup := extraKeys[key]; dup {
						fallback = true
						return false
					}
					extraKeys[key] = struct{}{}
					seenKeyCount++
				}

				valBytes := itemBytes[valStart:valEnd]
				switch key {
				case "type":
					if s, ok := decodeOpenAIJSONStringSpan(valBytes); ok {
						rec.typ = s
					}
				case "role":
					if s, ok := decodeOpenAIJSONStringSpan(valBytes); ok {
						roleStr = s
					}
				case "id":
					rec.hasID = true
					idMemberIdx = memberIdx
					idValEnd = valEnd
					// Locate the opening '"' of `"id"` by scanning back past ':' and key.
					colon := valStart - 1
					for colon >= 0 && itemBytes[colon] != ':' {
						colon--
					}
					kEnd := colon - 1
					for kEnd >= 0 && itemBytes[kEnd] != '"' {
						kEnd--
					}
					idKeyStart = kEnd - 3 // `"id"` is 4 bytes, unescaped
					if s, ok := decodeOpenAIJSONStringSpan(valBytes); ok {
						rec.id = s
						rec.idIsString = true
					}
				case "call_id":
					rec.hasCallID = true
					if s, ok := decodeOpenAIJSONStringSpan(valBytes); ok {
						rec.callID = s
						rec.callIDIsString = true
					}
				case "name":
					if s, ok := decodeOpenAIJSONStringSpan(valBytes); ok {
						rec.name = s
						rec.nameIsString = true
					}
				case "summary":
					rec.hasSummary = true
					rec.summaryIsNull = bytes.Equal(valBytes, []byte("null"))
				case "content":
					hasContent = true
					contentStart = valStart
					contentEnd = valEnd
				case "tools":
					hasItemTools = true
					toolsStart = valStart
					toolsEnd = valEnd
				case "internal_chat_message_metadata_passthrough":
					fallback = true
					return false
				}
				return true
			})
			if !objOK || fallback {
				fallback = true
				return false
			}
			// Pre-compute direct byte range to strip `"id"` without sjson allocation
			// when a reasoning item only needs its id removed.
			if rec.typ == "reasoning" && rec.hasID && seenKeyCount > 1 && idKeyStart > 0 && idKeyStart+4 <= len(itemBytes) &&
				string(itemBytes[idKeyStart:idKeyStart+4]) == `"id"` {
				if idMemberIdx > 0 {
					// Delete preceding comma through end of id value.
					comma := idKeyStart - 1
					for comma >= 0 && (itemBytes[comma] == ' ' || itemBytes[comma] == '\t' || itemBytes[comma] == '\n' || itemBytes[comma] == '\r') {
						comma--
					}
					if comma >= 0 && itemBytes[comma] == ',' {
						rec.omitStart = comma
						rec.omitEnd = idValEnd
					}
				} else {
					// First field: delete from key start through trailing comma.
					comma := skipOpenAIJSONSpace(itemBytes, idValEnd)
					if comma < len(itemBytes) && itemBytes[comma] == ',' {
						rec.omitStart = idKeyStart
						rec.omitEnd = comma + 1
					}
				}
			}
			if rec.typ == "reasoning" && hasContent && contentEnd > contentStart && itemBytes[contentStart] == '[' {
				inner := skipOpenAIJSONSpace(itemBytes[contentStart:contentEnd], 1)
				if inner < contentEnd-contentStart && itemBytes[contentStart+inner] != ']' {
					rec.hasNonEmptyContentArr = true
				}
			}

			// Fallback checks for rare item shapes handled by map transform.
			if roleStr == "system" || strings.TrimSpace(roleStr) == "tool" {
				fallback = true
				return false
			}
			trimmedType := strings.TrimSpace(rec.typ)
			if strings.EqualFold(trimmedType, "function_call") && strings.EqualFold(strings.TrimSpace(rec.name), codexReservedPythonToolName) {
				fallback = true
				return false
			}
			if codexInputItemRequiresName(rec.typ) && strings.TrimSpace(rec.name) == "" {
				fallback = true
				return false
			}
			if rec.typ == "item_reference" {
				needsToolContinuation = true
				if rec.idIsString && strings.HasPrefix(strings.TrimSpace(rec.id), "call_") {
					fallback = true
					return false
				}
			}
			if isCodexToolCallItemType(rec.typ) {
				needsToolContinuation = true
			}
			if rec.typ == "additional_tools" {
				if rec.idIsString && normalizeCodexAdditionalToolsID(rec.id) != rec.id {
					fallback = true
					return false
				}
			}
			if strings.EqualFold(trimmedType, "additional_tools") || strings.EqualFold(trimmedType, "tool_search_output") {
				if hasItemTools {
					itemToolsRaw := itemBytes[toolsStart:toolsEnd]
					if containsASCIIFold(itemToolsRaw, []byte(codexReservedPythonToolName)) {
						fallback = true
						return false
					}
					if trimmedType == openAIAdditionalToolsItemType && bytes.Contains(itemToolsRaw, []byte("web_search")) {
						itemToolsRes := gjson.Result{Type: gjson.JSON, Raw: openAIWSPayloadStringView(itemToolsRaw)}
						if gjsonToolsContainWebSearch(itemToolsRes) {
							additionalToolsHasWebSearch = true
						}
					}
				}
			}
			if trimmedType == openAIWebSearchCallItemType {
				hasWebSearchCall = true
			}
			if trimmedType == "message" && hasContent && contentEnd > contentStart && itemBytes[contentStart] == '[' {
				contentBytes := itemBytes[contentStart:contentEnd]
				contentOK := walkOpenAIJSONArrayItemsSWAR(contentBytes, func(pStart, pEnd int) bool {
					partBytes := contentBytes[pStart:pEnd]
					if len(partBytes) == 0 || partBytes[0] != '{' {
						return true
					}
					partOK := walkOpenAIJSONObjectFieldsSWAR(partBytes, func(pk string, pvStart, pvEnd int) bool {
						if pk == "text" && (pvStart >= pvEnd || partBytes[pvStart] != '"') {
							fallback = true
							return false
						}
						return true
					})
					if !partOK || fallback {
						fallback = true
						return false
					}
					return true
				})
				if !contentOK || fallback {
					fallback = true
					return false
				}
			}

			items = append(items, rec)
			return true
		})
		if !arrayOK || fallback {
			return out, nil
		}
	}

	// If history replays web_search_call without a declared web_search tool,
	// fall back to the map transform to inject it.
	if hasWebSearchCall && !topToolsHasWebSearch && !additionalToolsHasWebSearch {
		return out, nil
	}

	// =========================================================================
	// COMMITTED: All fallback checks passed! From here on we apply the exact
	// Codex OAuth transform, metadata updates, and orphan cleanup in-place.
	// =========================================================================

	result := codexTransformResult{}
	if normalizedModel != "" {
		if modelStr != normalizedModel {
			encoded, err := marshalOpenAIUpstreamJSON(normalizedModel)
			if err != nil {
				return out, err
			}
			setField("model", encoded)
			result.Modified = true
		}
		result.NormalizedModel = normalizedModel
	}

	// store=false, stream=true
	if storeRaw, exists := getField("store"); !exists || !bytes.Equal(storeRaw, []byte("false")) {
		setField("store", []byte("false"))
		result.Modified = true
	}
	if streamRaw, exists := getField("stream"); !exists || !bytes.Equal(streamRaw, []byte("true")) {
		setField("stream", []byte("true"))
		result.Modified = true
	}

	// Strip unsupported ChatGPT internal Codex fields.
	for _, key := range openAICodexOAuthUnsupportedFields {
		if deleteField(key) {
			result.Modified = true
		}
	}

	// ensureCodexReasoningInclude
	if reasoningRaw, exists := getField("reasoning"); exists && len(reasoningRaw) > 0 && reasoningRaw[0] == '{' {
		innerPos := skipOpenAIJSONSpace(reasoningRaw, 1)
		if innerPos < len(reasoningRaw) && reasoningRaw[innerPos] != '}' {
			const encrypted = "reasoning.encrypted_content"
			incRaw, hasInc := getField("include")
			if !hasInc || bytes.Equal(incRaw, []byte("null")) {
				setField("include", []byte(`["reasoning.encrypted_content"]`))
				result.Modified = true
			} else if len(incRaw) > 0 && incRaw[0] == '[' && !bytes.Equal(bytes.TrimSpace(incRaw), []byte(`["reasoning.encrypted_content"]`)) {
				var incSlice []any
				if err := decodeOpenAIJSONUseNumber(incRaw, &incSlice); err == nil {
					found := false
					for _, v := range incSlice {
						if s, ok := v.(string); ok && s == encrypted {
							found = true
							break
						}
					}
					if !found {
						incSlice = append(incSlice, encrypted)
						if encoded, err := marshalOpenAIUpstreamJSON(incSlice); err == nil {
							setField("include", encoded)
							result.Modified = true
						}
					}
				}
			}
		}
	}

	if pckRaw, exists := getField("prompt_cache_key"); exists {
		if s, ok := decodeOpenAIJSONStringSpan(pckRaw); ok {
			result.PromptCacheKey = strings.TrimSpace(s)
		}
	}

	// applyInstructions
	instructionsRaw, hasInstructions := getField("instructions")
	instructionsEmpty := true
	if hasInstructions {
		if s, ok := decodeOpenAIJSONStringSpan(instructionsRaw); ok && strings.TrimSpace(s) != "" {
			instructionsEmpty = false
		}
	}
	if instructionsEmpty {
		encoded, err := marshalOpenAIUpstreamJSON(defaultCodexSynthInstructions(normalizedModel))
		if err != nil {
			return out, err
		}
		setField("instructions", encoded)
		instructionsRaw = encoded
		hasInstructions = true
		instructionsEmpty = false
		result.Modified = true
	}

	// Apply filterCodexInputWithOptions per item, patching ONLY items that change.
	if hasInput {
		result.Modified = true
		for i := range items {
			it := &items[i]
			if !it.isObj {
				continue
			}
			itemRaw := inputRaw[it.rawStart:it.rawEnd]
			if it.typ == "reasoning" {
				needDelID := it.hasID
				needDelCallID := it.hasCallID
				needSummary := !it.hasSummary || it.summaryIsNull
				needDelContent := in.StripReasoningContent && it.hasNonEmptyContentArr
				if needDelID && !needDelCallID && !needSummary && !needDelContent && it.omitEnd > it.omitStart {
					// Zero-alloc direct splice during final assembly.
					continue
				}
				it.omitStart, it.omitEnd = 0, 0
				if needDelID || needDelCallID || needSummary || needDelContent {
					cur := itemRaw
					var err error
					if needDelID {
						cur, err = sjson.DeleteBytes(cur, "id")
						if err != nil {
							return out, err
						}
					}
					if needDelCallID {
						cur, err = sjson.DeleteBytes(cur, "call_id")
						if err != nil {
							return out, err
						}
					}
					if needDelContent {
						cur, err = sjson.DeleteBytes(cur, "content")
						if err != nil {
							return out, err
						}
					}
					if needSummary {
						cur, err = sjson.SetRawBytes(cur, "summary", []byte("[]"))
						if err != nil {
							return out, err
						}
					}
					it.patchedRaw = cur
				}
				continue
			}

			if it.typ == "item_reference" {
				if !needsToolContinuation {
					it.dropped = true
					continue
				}
				it.postID = it.id
				continue
			}

			it.postCallID = it.callID
			it.postID = it.id
			setCallID := false
			delCallID := false
			delID := false

			if isCodexToolCallItemType(it.typ) {
				isExternalMsg := strings.EqualFold(strings.TrimSpace(it.typ), "function_call_output") &&
					(!it.hasCallID || (it.callIDIsString && strings.TrimSpace(it.callID) == "")) &&
					it.nameIsString && strings.TrimSpace(it.name) != ""
				if !isExternalMsg {
					callID := ""
					if it.callIDIsString {
						callID = it.callID
					}
					if !it.callIDIsString || strings.TrimSpace(callID) == "" {
						if it.idIsString && strings.TrimSpace(it.id) != "" {
							callID = it.id
							setCallID = true
						}
					}
					if callID != "" {
						fixed := normalizeCodexCallIDForItemType(it.typ, callID)
						if fixed != callID {
							callID = fixed
							setCallID = true
						}
					}
					it.postCallID = callID
				}
			} else if it.hasCallID {
				delCallID = true
				it.postCallID = ""
			}

			if it.typ != "additional_tools" {
				if !needsToolContinuation {
					if it.hasID {
						delID = true
						it.postID = ""
					}
				} else if it.idIsString && shouldStripOpenAIResponsesInputItemID(it.typ, it.id) {
					delID = true
					it.postID = ""
				}
			}

			if setCallID || delCallID || delID {
				cur := itemRaw
				var err error
				if setCallID {
					cur, err = sjson.SetBytes(cur, "call_id", it.postCallID)
					if err != nil {
						return out, err
					}
				}
				if delCallID {
					cur, err = sjson.DeleteBytes(cur, "call_id")
					if err != nil {
						return out, err
					}
				}
				if delID {
					cur, err = sjson.DeleteBytes(cur, "id")
					if err != nil {
						return out, err
					}
				}
				it.patchedRaw = cur
			}
		}
	}

	// Delete previous_response_id for HTTP OAuth (same as Forward line 695).
	if in.DeletePreviousResponseID {
		deleteField("previous_response_id")
		hasPrevRespID = false
	}

	// Orphan tool output cleanup (same as Forward line 742).
	if hasInput && !hasPrevRespID && len(items) > 0 {
		var toolCallIDs map[string]struct{}
		var referenceIDs map[string]struct{}
		hasAnyToolOutput := false
		for i := range items {
			it := &items[i]
			if it.dropped || !it.isObj {
				continue
			}
			trimmedType := strings.TrimSpace(it.typ)
			if trimmedType == "item_reference" {
				if id := strings.TrimSpace(it.postID); id != "" {
					if referenceIDs == nil {
						referenceIDs = make(map[string]struct{})
					}
					referenceIDs[id] = struct{}{}
				}
				continue
			}
			if isCodexToolCallOutputItemType(trimmedType) {
				hasAnyToolOutput = true
				continue
			}
			if !isCodexToolCallContextItemType(trimmedType) {
				continue
			}
			id := strings.TrimSpace(it.postCallID)
			if id == "" {
				id = strings.TrimSpace(it.postID)
			}
			if id != "" {
				if toolCallIDs == nil {
					toolCallIDs = make(map[string]struct{}, 16)
				}
				toolCallIDs[id] = struct{}{}
			}
		}
		if hasAnyToolOutput {
			for i := range items {
				it := &items[i]
				if it.dropped || !it.isObj {
					continue
				}
				if !isCodexToolCallOutputItemType(strings.TrimSpace(it.typ)) {
					continue
				}
				callID := strings.TrimSpace(it.postCallID)
				if isStandaloneNamedFunctionCallOutput(it.typ, callID, it.name) {
					continue
				}
				_, hasCall := toolCallIDs[callID]
				_, hasRef := referenceIDs[callID]
				if callID != "" && (hasCall || hasRef) {
					continue
				}
				it.dropped = true
			}
		}
	}
	out.OrphanCleanupDone = true

	// Apply client_metadata, account identity, and fingerprint convergence using
	// the exact existing map helpers on a tiny 2-key map.
	metaMap := make(map[string]any, 2)
	if cmRaw, exists := getField("client_metadata"); exists {
		var cmVal any
		if err := decodeOpenAIJSONUseNumber(cmRaw, &cmVal); err == nil {
			metaMap["client_metadata"] = cmVal
		}
	}
	if pckRaw, exists := getField("prompt_cache_key"); exists {
		var pckVal any
		if err := decodeOpenAIJSONUseNumber(pckRaw, &pckVal); err == nil {
			metaMap["prompt_cache_key"] = pckVal
		}
	}
	metaChanged := applyCodexClientMetadata(metaMap, in.Account)
	if currentClientPCK, ok := metaMap["prompt_cache_key"].(string); ok {
		out.ClientPromptCacheKey = currentClientPCK
	}
	if applyCodexAccountIdentityClientMetadataMap(metaMap, in.IdentitySource, in.APIKeyID, in.ClientSessionID) {
		metaChanged = true
	}
	if in.FingerprintIDs != nil {
		if applyCodexFingerprintClientMetadata(metaMap, in.FingerprintIDs) {
			metaChanged = true
		}
	}
	if finalPCK, ok := metaMap["prompt_cache_key"].(string); ok {
		out.FinalPromptCacheKey = finalPCK
	}
	if metaChanged {
		if cmVal, exists := metaMap["client_metadata"]; exists {
			encoded, err := marshalOpenAIUpstreamJSON(cmVal)
			if err != nil {
				return out, err
			}
			setField("client_metadata", encoded)
		}
		if pckVal, exists := metaMap["prompt_cache_key"]; exists {
			encoded, err := marshalOpenAIUpstreamJSON(pckVal)
			if err != nil {
				return out, err
			}
			setField("prompt_cache_key", encoded)
		}
	}

	// Single pre-sized serialization of the entire request body, copying all
	// untouched multi-MB input item slices verbatim.
	totalSize := 2 // '{' + '}'
	firstTop := true
	for i := range fields {
		f := &fields[i]
		if f.deleted {
			continue
		}
		if !firstTop {
			totalSize++ // ','
		}
		firstTop = false
		totalSize += len(f.key) + 3 // '"' + key + '":'
		if f.key == "input" && hasInput {
			totalSize += 2 // '[' + ']'
			firstItem := true
			for j := range items {
				it := &items[j]
				if it.dropped {
					continue
				}
				if !firstItem {
					totalSize++
				}
				firstItem = false
				if it.patchedRaw != nil {
					totalSize += len(it.patchedRaw)
				} else if it.omitEnd > it.omitStart {
					totalSize += (it.rawEnd - it.rawStart) - (it.omitEnd - it.omitStart)
				} else {
					totalSize += it.rawEnd - it.rawStart
				}
			}
		} else {
			totalSize += len(f.rawVal)
		}
	}

	assembled := make([]byte, 0, totalSize)
	assembled = append(assembled, '{')
	firstTop = true
	for i := range fields {
		f := &fields[i]
		if f.deleted {
			continue
		}
		if !firstTop {
			assembled = append(assembled, ',')
		}
		firstTop = false
		assembled = append(assembled, '"')
		assembled = append(assembled, f.key...)
		assembled = append(assembled, '"', ':')
		if f.key == "input" && hasInput {
			assembled = append(assembled, '[')
			firstItem := true
			for j := range items {
				it := &items[j]
				if it.dropped {
					continue
				}
				if !firstItem {
					assembled = append(assembled, ',')
				}
				firstItem = false
				if it.patchedRaw != nil {
					assembled = append(assembled, it.patchedRaw...)
				} else if it.omitEnd > it.omitStart {
					raw := inputRaw[it.rawStart:it.rawEnd]
					assembled = append(assembled, raw[:it.omitStart]...)
					assembled = append(assembled, raw[it.omitEnd:]...)
				} else {
					assembled = append(assembled, inputRaw[it.rawStart:it.rawEnd]...)
				}
			}
			assembled = append(assembled, ']')
		} else {
			assembled = append(assembled, f.rawVal...)
		}
	}
	assembled = append(assembled, '}')

	// Populate lightweight post-transform view fields so Forward does not need to
	// re-scan the multi-MB serialized body.
	out.Handled = true
	out.Body = assembled
	out.Result = result
	out.Model = strings.Clone(normalizedModel)
	if reasoningRaw, exists := getField("reasoning"); exists {
		if effort := parseRawJSONView(reasoningRaw).Get("effort"); effort.Exists() {
			out.ReasoningEffort = strings.Clone(strings.TrimSpace(effort.String()))
		}
	}
	if reTopRaw, exists := getField("reasoning_effort"); exists {
		out.ReasoningEffortTop = strings.Clone(strings.TrimSpace(parseRawJSONView(reTopRaw).String()))
	}
	out.HasInstructions = hasInstructions
	if hasInstructions {
		out.InstructionsRaw = string(instructionsRaw)
	}
	out.InstructionsEmpty = instructionsEmpty
	_, out.HasPreviousResponse = getField("previous_response_id")
	return out, nil
}
