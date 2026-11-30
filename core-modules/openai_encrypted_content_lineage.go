package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// invalid_encrypted_content 失效密文 lineage。
//
// 上游判定某轮请求中的加密 reasoning/compaction 项不可解后，同一失效密文会随
// 客户端维护的会话历史在后续每一轮重新出现，重复触发"整包被拒→剥离→重试/
// 重连"。这里按会话记录已被上游拒绝过的 encrypted_content 摘要
// （OpenAIWSStateStore，带 TTL 与容量自保护）；后续请求进场时仅剥离摘要命中
// 的项，新生成的密文摘要不同，不会被误删。

const openAIWSFallbackReasonInvalidEncryptedContent = "invalid_encrypted_content"

// openAIWSIngressSessionHashContextKey 在 gin context 中携带 ingress 会话哈希，
// 供 HTTP bridge turn 内的 lineage 记录复用同一会话键。
const openAIWSIngressSessionHashContextKey = "openai_ws_ingress_session_hash"

// openAIStreamInvalidEncryptedContentContextKey 标记本次上游流内出现过
// invalid_encrypted_content 拒绝（error / response.failed 事件）。流内拒绝发生时
// 尚未提交输出且输入可安全恢复时，由 Forward 在同账号重试一次；其他情况
// 读取该标记补记 lineage，让下一轮进场预剥离可明确归属的同一失效密文。
const openAIStreamInvalidEncryptedContentContextKey = "openai_stream_invalid_encrypted_content"

// isOpenAIInvalidEncryptedContentPayload 判断一段上游 JSON 错误载荷是否为明确的
// invalid_encrypted_content 拒绝（显式错误码优先，缺码时才匹配固定诊断文案），
// 避免与普通 400 / 鉴权 / 限流 / 传输错误混淆。
func isOpenAIInvalidEncryptedContentPayload(raw []byte) bool {
	if !gjson.ValidBytes(raw) {
		return false
	}
	if code := extractUpstreamErrorCode(raw); code != "" {
		return code == "invalid_encrypted_content"
	}
	message := strings.ToLower(strings.TrimSpace(extractUpstreamErrorMessage(raw)))
	return strings.HasPrefix(message, "the encrypted content ") &&
		strings.Contains(message, "could not be verified") &&
		strings.Contains(message, "could not be decrypted or parsed")
}

// isOpenAIInvalidEncryptedContentEvent 判断流内 error / response.failed 事件是否
// 为上游 invalid_encrypted_content 拒绝，并覆盖 response.failed 嵌套的 response.error。
func isOpenAIInvalidEncryptedContentEvent(payload []byte) bool {
	if isOpenAIInvalidEncryptedContentPayload(payload) {
		return true
	}
	nested := gjson.GetBytes(payload, "response.error")
	if !nested.IsObject() {
		return false
	}
	return isOpenAIInvalidEncryptedContentPayload([]byte(`{"error":` + nested.Raw + `}`))
}

func markOpenAIStreamInvalidEncryptedContent(c *gin.Context, rejection []byte) {
	if c != nil {
		if len(rejection) > openAIEncryptedErrorLimit {
			rejection = compactOpenAIEncryptedRejection(rejection)
		}
		c.Set(openAIStreamInvalidEncryptedContentContextKey, true)
		c.Set(openAIStreamEncryptedRejectionContextKey, append([]byte(nil), rejection...))
	}
}

// takeOpenAIStreamInvalidEncryptedContent 读取并清除流内拒绝标记，避免同一请求
// 内后续尝试误用上一次尝试遗留的标记。
func takeOpenAIStreamInvalidEncryptedContent(c *gin.Context) bool {
	if c == nil {
		return false
	}
	value, ok := c.Get(openAIStreamInvalidEncryptedContentContextKey)
	if !ok {
		return false
	}
	c.Set(openAIStreamInvalidEncryptedContentContextKey, false)
	flagged, _ := value.(bool)
	return flagged
}

func openAIEncryptedContentDigest(encrypted string) string {
	sum := sha256.Sum256([]byte(encrypted))
	return hex.EncodeToString(sum[:])
}

const openAIEncryptedToolPlaceholder = "[Encrypted tool output omitted: ciphertext belongs to another session or account.]"

// Hash the decoded block to match the same history across changes in JSON
// whitespace, key order, and escapes. The prefix cannot collide with a hex
// reasoning digest. Only call this on a decryption rejection or known lineage.
func openAIEncryptedToolKey(part map[string]any) string {
	return openAIEncryptedPartKey("output", part)
}

func openAIEncryptedPartKey(field string, part map[string]any) string {
	raw, err := json.Marshal(part)
	if err != nil {
		return ""
	}
	if field == "content" {
		return "msg:" + openAIEncryptedContentDigest(string(raw))
	}
	return "tool:" + openAIEncryptedContentDigest(string(raw))
}

// Keep the decoded payload selection aligned with openAIRequestPayloadView.
func openAIEncryptedPayloadObject(body map[string]any) map[string]any {
	kind, _ := body["type"].(string)
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(kind)), "response.") {
		if response, ok := body["response"].(map[string]any); ok {
			return response
		}
	}
	return body
}

func openAIEncryptedItemParts(item map[string]any) (string, []any) {
	kind, _ := item["type"].(string)
	field := openAIEncryptedPartsField(kind)
	if _, typed := item["type"]; !typed {
		if role, _ := item["role"].(string); strings.TrimSpace(role) != "" {
			field = "content"
		}
	}
	if field == "output" {
		if part, ok := item[field].(map[string]any); ok {
			return field, []any{part}
		}
	}
	if field == "" {
		return "", nil
	}
	parts, _ := item[field].([]any)
	return field, parts
}

func openAIEncryptedToolOutputKeys(body []byte) []string {
	var input any
	if decodeOpenAIJSONUseNumber([]byte(openAIRequestPayloadView(body).Get("input").Raw), &input) != nil {
		return nil
	}
	var tools, messages []string
	visit := func(value any) {
		item, _ := value.(map[string]any)
		switch item["type"] {
		case "message":
			messages = append(messages, openAIOptionalCipherKeys(item)...)
		case "function_call_output":
			tools = append(tools, openAIOptionalCipherKeys(item)...)
		}
		field, parts := openAIEncryptedItemParts(item)
		for _, value := range parts {
			part, _ := value.(map[string]any)
			if part["type"] == "encrypted_content" {
				key := openAIEncryptedPartKey(field, part)
				if key == "" {
					continue
				}
				if field == "output" {
					tools = append(tools, key)
				} else {
					messages = append(messages, key)
				}
			}
		}
	}
	switch input := input.(type) {
	case []any:
		for _, item := range input {
			visit(item)
		}
	case map[string]any:
		visit(input)
	}
	if len(tools) > 0 {
		return tools
	}
	return messages
}

// The body is the actual upstream attempt, with only the rejected tool
// blocks replaced. Keep these bytes and the original diagnostics out of Error.
type openAIEncryptedToolRetry struct {
	body []byte
	keys []string
}

func (*openAIEncryptedToolRetry) Error() string {
	return "upstream rejected encrypted tool output before output"
}

func newOpenAIEncryptedToolRetry(body, rejection []byte) *openAIEncryptedToolRetry {
	if openAIEncryptedRejectionHasOutputUsage(rejection) {
		return nil
	}
	code, message := openAIEncryptedRejectionFields(rejection)
	if !isOpenAIEncryptedToolDiagnostic(code, message) || !openAIEncryptedRequestInputUnambiguous(body) {
		return nil
	}
	keys := openAIEncryptedToolOutputKeys(body)
	updated := openAIEncryptedRetryBody(body, keys)
	if updated == nil {
		return nil
	}
	return &openAIEncryptedToolRetry{body: updated, keys: keys}
}

type openAIEncryptedAttemptRetry struct {
	body               []byte
	lineageKeys        []string
	degradedCompaction bool
}

func (*openAIEncryptedAttemptRetry) Error() string {
	return "upstream rejected encrypted content before output"
}

func newOpenAIEncryptedAttemptRetry(body, rejection []byte) *openAIEncryptedAttemptRetry {
	if openAIEncryptedRejectionHasOutputUsage(rejection) {
		return nil
	}
	keys := openAIEncryptedRecoveryKeys(body, rejection, true)
	if len(keys) > 0 {
		updated := openAIEncryptedRetryBody(body, keys)
		if updated == nil {
			return nil
		}
		return &openAIEncryptedAttemptRetry{body: updated, lineageKeys: keys}
	}
	code, message := openAIEncryptedRejectionFields(rejection)
	if !strings.EqualFold(strings.TrimSpace(code), "invalid_encrypted_content") ||
		strings.TrimSpace(message) != openAIEncryptedErrorRedacted || !openAIEncryptedRequestInputUnambiguous(body) {
		return nil
	}
	return openAIRedactedEncryptedAttempt(body)
}

func openAIEncryptedRejectionHasOutputUsage(rejection []byte) bool {
	if u, ok := extractOpenAIUsageFromJSONBytes(rejection); ok && (u.OutputTokens > 0 || u.ImageOutputTokens > 0) {
		return true
	}
	for _, prefix := range []string{"", "response.", "data.", "data.response."} {
		for _, field := range []string{"output_text", "arguments"} {
			if openAIStringFieldNonEmpty(gjson.GetBytes(rejection, prefix+field)) {
				return true
			}
		}
		if out := gjson.GetBytes(rejection, prefix+"output"); (out.IsArray() && out.Get("0").Exists()) || openAIStringFieldNonEmpty(out) {
			return true
		}
	}
	if openAIRejectionPayloadHasGeneratedOutput(rejection) {
		return true
	}
	if bytes.Contains(rejection, []byte("image")) || bytes.Contains(rejection, []byte("b64_json")) ||
		bytes.Contains(rejection, []byte(`"url"`)) || bytes.Contains(rejection, []byte(`"result"`)) ||
		bytes.Contains(rejection, []byte(`\u`)) {
		imgs := newOpenAIImageOutputCounter()
		imgs.AddSSEData(rejection)
		imgs.AddJSONResponse(rejection)
		if imgs.Count() > 0 {
			return true
		}
	}
	if len(rejection) > 0 && rawJSONPrefixReportsOutputProgress(rejection) {
		return true
	}
	return false
}

func openAIRejectionPayloadHasGeneratedOutput(payload []byte) bool {
	if len(payload) == 0 || (!bytes.Contains(payload, []byte(`"output"`)) &&
		!bytes.Contains(payload, []byte(`"choices"`)) &&
		!bytes.Contains(payload, []byte(`"item"`)) &&
		!bytes.Contains(payload, []byte(`"part"`)) &&
		!bytes.Contains(payload, []byte(`"arguments"`)) &&
		!bytes.Contains(payload, []byte(`"text"`)) &&
		!bytes.Contains(payload, []byte(`"refusal"`)) &&
		!bytes.Contains(payload, []byte(`"transcript"`)) &&
		!bytes.Contains(payload, []byte(`\u`))) || !gjson.ValidBytes(payload) {
		return false
	}
	root := gjson.ParseBytes(payload)
	for _, path := range []string{"response.output", "output", "data.response.output", "data.output"} {
		if openAIResponseOutputArrayHasGeneratedContent(root.Get(path)) {
			return true
		}
	}
	for _, path := range []string{"item", "data.item"} {
		if openAIResponseOutputItemHasGeneratedContent(root.Get(path)) {
			return true
		}
	}
	for _, path := range []string{"part", "data.part"} {
		if part := root.Get(path); part.IsObject() && openAIContentValueHasGeneratedOutput(part) {
			return true
		}
	}
	eventType := strings.TrimSpace(root.Get("type").String())
	if eventType == "" {
		eventType = strings.TrimSpace(root.Get("data.type").String())
	}
	if strings.HasPrefix(eventType, "response.") && strings.HasSuffix(eventType, ".done") {
		for _, prefix := range []string{"", "data."} {
			if openAIStringFieldNonEmpty(root.Get(prefix+"arguments")) ||
				openAIStringFieldNonEmpty(root.Get(prefix+"input")) ||
				openAIStringFieldNonEmpty(root.Get(prefix+"text")) ||
				openAIStringFieldNonEmpty(root.Get(prefix+"refusal")) ||
				openAIStringFieldNonEmpty(root.Get(prefix+"transcript")) {
				return true
			}
		}
	}
	for _, path := range []string{"choices", "data.choices"} {
		for _, choice := range root.Get(path).Array() {
			if openAIChoiceHasGeneratedContent(choice) {
				return true
			}
		}
	}
	return false
}

func openAIStringFieldNonEmpty(v gjson.Result) bool {
	return v.Type == gjson.String && strings.TrimSpace(v.String()) != ""
}

func openAIObjectHasGeneratedCall(fc gjson.Result) bool {
	return fc.IsObject() && (openAIStringFieldNonEmpty(fc.Get("name")) || openAIStringFieldNonEmpty(fc.Get("arguments")))
}

func openAIObjectHasGeneratedAudio(audio gjson.Result) bool {
	return audio.IsObject() && (openAIStringFieldNonEmpty(audio.Get("data")) ||
		openAIStringFieldNonEmpty(audio.Get("transcript")) ||
		openAIStringFieldNonEmpty(audio.Get("id")))
}

func openAIContentValueHasGeneratedOutput(v gjson.Result) bool {
	switch {
	case v.Type == gjson.String:
		return strings.TrimSpace(v.String()) != ""
	case v.IsArray():
		for _, part := range v.Array() {
			if part.Type == gjson.String && strings.TrimSpace(part.String()) != "" {
				return true
			}
			if !part.IsObject() {
				continue
			}
			if openAIStringFieldNonEmpty(part.Get("text")) ||
				openAIStringFieldNonEmpty(part.Get("refusal")) ||
				openAIStringFieldNonEmpty(part.Get("transcript")) ||
				openAIStringFieldNonEmpty(part.Get("data")) ||
				openAIObjectHasGeneratedAudio(part.Get("audio")) ||
				openAIObjectHasGeneratedAudio(part.Get("input_audio")) {
				return true
			}
		}
	case v.IsObject():
		return openAIStringFieldNonEmpty(v.Get("text")) ||
			openAIStringFieldNonEmpty(v.Get("refusal")) ||
			openAIStringFieldNonEmpty(v.Get("transcript")) ||
			openAIStringFieldNonEmpty(v.Get("data")) ||
			openAIObjectHasGeneratedAudio(v.Get("audio"))
	}
	return false
}

func openAIChoiceHasGeneratedContent(choice gjson.Result) bool {
	if !choice.IsObject() {
		return false
	}
	if openAIStringFieldNonEmpty(choice.Get("text")) {
		return true
	}
	for _, msgPath := range []string{"message", "delta"} {
		msg := choice.Get(msgPath)
		if !msg.IsObject() {
			continue
		}
		if openAIContentValueHasGeneratedOutput(msg.Get("content")) ||
			openAIStringFieldNonEmpty(msg.Get("refusal")) ||
			openAIStringFieldNonEmpty(msg.Get("reasoning_content")) ||
			openAIStringFieldNonEmpty(msg.Get("reasoning")) ||
			openAIObjectHasGeneratedCall(msg.Get("function_call")) ||
			openAIObjectHasGeneratedAudio(msg.Get("audio")) ||
			len(msg.Get("tool_calls").Array()) > 0 {
			return true
		}
	}
	return false
}

func openAIResponseOutputItemHasGeneratedContent(item gjson.Result) bool {
	if !item.IsObject() {
		return false
	}
	if openAIStringFieldNonEmpty(item.Get("arguments")) ||
		openAIStringFieldNonEmpty(item.Get("input")) ||
		openAIStringFieldNonEmpty(item.Get("result")) ||
		openAIStringFieldNonEmpty(item.Get("text")) ||
		openAIStringFieldNonEmpty(item.Get("refusal")) ||
		openAIStringFieldNonEmpty(item.Get("audio")) ||
		openAIStringFieldNonEmpty(item.Get("data")) ||
		openAIContentValueHasGeneratedOutput(item.Get("content")) ||
		openAIContentValueHasGeneratedOutput(item.Get("summary")) {
		return true
	}
	kind := strings.TrimSpace(item.Get("type").String())
	if isOpenAICompactionItemKind(kind) && openAIStringFieldNonEmpty(item.Get("encrypted_content")) {
		return true
	}
	return strings.HasSuffix(kind, "_call") || strings.HasSuffix(kind, "_call_output")
}

func openAIResponseOutputArrayHasGeneratedContent(arr gjson.Result) bool {
	if !arr.IsArray() {
		return false
	}
	for _, item := range arr.Array() {
		if openAIResponseOutputItemHasGeneratedContent(item) {
			return true
		}
	}
	return false
}

func openAIEncryptedRetryBody(body []byte, keys []string) []byte {
	updated, count, err := stripOpenAIInvalidEncryptedContentRaw(body, openAIEncryptedDigestSet(keys))
	if err != nil || count == 0 {
		return nil
	}
	if !gjson.GetBytes(updated, openAIEncryptedRawInputPath(updated)).Exists() &&
		strings.TrimSpace(gjson.GetBytes(updated, "previous_response_id").String()) == "" {
		return nil
	}
	return updated
}

func openAIEncryptedRawInputPath(body []byte) string {
	root := parseRawJSONView(body)
	kind := strings.ToLower(strings.TrimSpace(root.Get("type").String()))
	if strings.HasPrefix(kind, "response.") && root.Get("response").IsObject() {
		return "response.input"
	}
	return "input"
}

func isVisibleOpenAITextContent(raw string) bool {
	s := strings.TrimSpace(raw)
	return s != "" && s != openAIEncryptedToolPlaceholder && s != openAICompactionPlaceholder
}

func hasVisibleOpenAIStringField(obj gjson.Result, path string) bool {
	v := obj.Get(path)
	return v.Type == gjson.String && isVisibleOpenAITextContent(v.Str)
}

func openAIMessageContentHasVisiblePart(content gjson.Result) bool {
	if content.Type == gjson.String {
		return isVisibleOpenAITextContent(content.Str)
	}
	if !content.IsArray() {
		return false
	}
	for _, part := range content.Array() {
		if part.Type == gjson.String {
			if isVisibleOpenAITextContent(part.Str) {
				return true
			}
			continue
		}
		if !part.IsObject() {
			continue
		}
		ptype := strings.TrimSpace(part.Get("type").String())
		if ptype == "encrypted_content" || ptype == "reasoning" || isOpenAICompactionItemKind(ptype) {
			continue
		}
		switch ptype {
		case "", "input_text", "output_text", "text", "summary_text":
			if hasVisibleOpenAIStringField(part, "text") {
				return true
			}
		case "refusal":
			if hasVisibleOpenAIStringField(part, "refusal") || hasVisibleOpenAIStringField(part, "text") {
				return true
			}
		case "input_image", "image_url", "input_file", "file", "input_audio", "output_audio", "audio":
			for _, field := range []string{"image_url", "image_url.url", "file_id", "file_data", "file_url", "data", "input_audio.data", "transcript"} {
				v := part.Get(field)
				if v.Type == gjson.String && strings.TrimSpace(v.Str) != "" {
					return true
				}
			}
			if ptype == "output_audio" {
				idVal := part.Get("id")
				if idVal.Type == gjson.String && strings.TrimSpace(idVal.Str) != "" {
					return true
				}
			}
		default:
			if hasVisibleOpenAIStringField(part, "text") {
				return true
			}
		}
	}
	return false
}

func openAIEncryptedRetryContextItem(item gjson.Result) bool {
	if !item.IsObject() {
		return false
	}
	kind := item.Get("type")
	switch strings.TrimSpace(kind.String()) {
	case "agent_message":
		if openAIMessageContentHasVisiblePart(item.Get("content")) {
			return true
		}
		txt := item.Get("text")
		return txt.Type == gjson.String && isVisibleOpenAITextContent(txt.Str)
	case "function_call", "function_call_output", "custom_tool_call", "custom_tool_call_output",
		"mcp_tool_call", "mcp_tool_call_output", "tool_search_call", "tool_search_output", "tool_search_call_output":
		return true
	case "compaction", "compaction_summary":
		ec := item.Get("encrypted_content")
		return (ec.Type == gjson.String && strings.TrimSpace(ec.Str) != "") || extractOpenAICompactionSummaryText(item.Get("summary").Value()) != ""
	}
	if kind.Exists() && strings.TrimSpace(kind.String()) != "message" {
		return false
	}
	role := strings.TrimSpace(item.Get("role").String())
	return (role == "user" || role == "assistant") && openAIMessageContentHasVisiblePart(item.Get("content"))
}

// The relay has removed all identifying evidence. Only this attempt may omit
// optional ciphertext. Copy untouched items directly, including opaque history.
func openAIRedactedEncryptedAttempt(body []byte) *openAIEncryptedAttemptRetry {
	return openAIRedactedEncryptedAttemptWithPlanA(body, false)
}

func openAIRedactedEncryptedAttemptWithPlanA(body []byte, includeTopLevelNonReasoning bool) *openAIEncryptedAttemptRetry {
	path := openAIEncryptedRawInputPath(body)
	input := gjson.GetBytes(body, path)
	if !input.IsArray() && !input.IsObject() {
		return nil
	}
	var items []string
	removedCiphertext, hasContext := false, false
	sourceItems := input.Array()
	if input.IsObject() {
		sourceItems = []gjson.Result{input}
	}
	for _, item := range sourceItems {
		raw, removed, err := openAIRedactedEncryptedItemWithOpts(item, includeTopLevelNonReasoning)
		if err != nil {
			return nil
		}
		removedCiphertext = removedCiphertext || removed
		if raw != "" {
			hasContext = hasContext || openAIEncryptedRetryContextItem(item)
			items = append(items, raw)
		}
	}
	if !removedCiphertext || !hasContext {
		return nil
	}
	if input.IsArray() {
		return &openAIEncryptedAttemptRetry{body: replaceOpenAIRawInput(body, input, items)}
	}
	updated, err := sjson.SetRawBytes(body, path, []byte(items[0]))
	if err != nil {
		return nil
	}
	return &openAIEncryptedAttemptRetry{body: updated}
}

// An empty result removes a reasoning item whose only field left was type.
func openAIRedactedEncryptedItem(item gjson.Result) (string, bool, error) {
	return openAIRedactedEncryptedItemWithOpts(item, false)
}

func openAIRedactedEncryptedItemWithOpts(item gjson.Result, includeTopLevelNonReasoning bool) (string, bool, error) {
	kind := item.Get("type").String()
	encrypted := item.Get("encrypted_content")
	reasoning := kind == "reasoning" && encrypted.Exists()
	topNonReasoning := includeTopLevelNonReasoning && hasOpenAIOptionalCipher(item)
	if !reasoning && !topNonReasoning && !hasOpenAIEncryptedPart(item, openAIEncryptedPartsField(kind)) {
		return item.Raw, false, nil
	}
	var decoded map[string]any
	if err := decodeOpenAIJSONUseNumber([]byte(item.Raw), &decoded); err != nil {
		return "", false, err
	}
	if reasoning {
		next, _, keep := sanitizeOpenAIRecoveryInputItem(decoded)
		removed := encrypted.Type == gjson.String && encrypted.Str != ""
		if !keep {
			return "", removed, nil
		}
		raw, err := marshalOpenAIUpstreamJSON(next)
		return string(raw), removed, err
	}
	changedParts := replaceOpenAIEncryptedParts(decoded, nil)
	if topNonReasoning && stripOpenAIOptionalCipherFields(decoded, nil) {
		raw, err := marshalOpenAIUpstreamJSON(decoded)
		return string(raw), true, err
	}
	if !changedParts {
		return item.Raw, false, nil
	}
	field, _ := openAIEncryptedItemParts(decoded)
	parts, err := marshalOpenAIUpstreamJSON(decoded[field])
	if err != nil {
		return "", false, err
	}
	raw, err := sjson.SetRaw(item.Raw, field, string(parts))
	return raw, true, err
}

func replaceOpenAIRejectedToolParts(item map[string]any, invalid map[string]struct{}) bool {
	return replaceOpenAIEncryptedParts(item, func(field string, part map[string]any) bool {
		_, hit := invalid[openAIEncryptedPartKey(field, part)]
		return hit
	})
}

// A nil match selects all optional blocks for the attempt-only redacted retry.
func replaceOpenAIEncryptedParts(item map[string]any, match func(string, map[string]any) bool) bool {
	field, parts := openAIEncryptedItemParts(item)
	textType := "input_text"
	if field == "content" && item["role"] == "assistant" {
		textType = "output_text"
	}
	changed := false
	for i, value := range parts {
		part, _ := value.(map[string]any)
		if part["type"] == "encrypted_content" && (match == nil || match(field, part)) {
			parts[i] = map[string]any{"type": textType, "text": openAIEncryptedToolPlaceholder}
			changed = true
		}
	}
	if changed {
		item[field] = parts
	}
	return changed
}

// openAIEncryptedRecoveryAmbiguous refuses to guess which of several ciphertexts
// failed, or to delete a compaction that may be the only conversation history.
// Null-only reasoning cleanup is still allowed for legacy provider compatibility.
func openAIEncryptedRecoveryAmbiguous(input any) bool {
	count := 0
	unsafe := false
	visit := func(value any) {
		item, ok := value.(map[string]any)
		if !ok {
			return
		}
		kind, _ := item["type"].(string)
		_, parts := openAIEncryptedItemParts(item)
		for _, part := range parts {
			if block, ok := part.(map[string]any); ok && block["type"] == "encrypted_content" {
				unsafe = true
				return
			}
		}
		encrypted, _ := item["encrypted_content"].(string)
		if encrypted == "" {
			return
		}
		count++
		if strings.TrimSpace(kind) != "reasoning" {
			unsafe = true
		}
	}
	switch items := input.(type) {
	case []any:
		for _, item := range items {
			visit(item)
		}
	case []map[string]any:
		for _, item := range items {
			visit(item)
		}
	case map[string]any:
		visit(items)
	}
	return unsafe || count > 1
}

// Keep provider-specific sanitization (for example non-native compaction recovery)
// independent of native OpenAI's opaque-history safety policy.
func trimOpenAIEncryptedReasoningItemsForRecovery(body map[string]any) bool {
	if openAIEncryptedRecoveryAmbiguous(body["input"]) {
		return false
	}
	return trimOpenAIEncryptedReasoningItems(body)
}

func sanitizeOpenAIRecoveryInputItem(item any) (any, bool, bool) {
	if value, ok := item.(map[string]any); ok {
		kind, _ := value["type"].(string)
		if strings.TrimSpace(kind) == "compaction" || strings.TrimSpace(kind) == "compaction_summary" {
			return item, false, true
		}
	}
	return sanitizeEncryptedReasoningInputItem(item)
}

// collectOpenAIEncryptedContentDigestsRaw only attributes a generic rejection
// when there is one reasoning ciphertext. Multiple or opaque-history items are
// not evidence that every input ciphertext is invalid. No plaintext is retained.
func collectOpenAIEncryptedContentDigestsRaw(payload []byte) []string {
	input := openAIRequestPayloadView(payload).Get("input")
	count := 0
	var digest string
	unsafe := false
	visit := func(item gjson.Result) {
		if hasOpenAIEncryptedPart(item, openAIEncryptedPartsField(item.Get("type").String())) {
			unsafe = true
			return
		}
		encrypted := item.Get("encrypted_content")
		if encrypted.Type != gjson.String || encrypted.String() == "" {
			return
		}
		count++
		if strings.TrimSpace(item.Get("type").String()) != "reasoning" {
			unsafe = true
			return
		}
		digest = openAIEncryptedContentDigest(encrypted.String())
	}
	if input.IsArray() {
		input.ForEach(func(_, item gjson.Result) bool { visit(item); return true })
	} else if input.IsObject() {
		visit(input)
	}
	if unsafe || count != 1 {
		return nil
	}
	return []string{digest}
}

// stripOpenAIInvalidEncryptedContentItems 剥离 input 中摘要命中 invalid 的密文
// 项，剥离语义与 trimOpenAIEncryptedReasoningItems 对齐：reasoning 仅剥
// encrypted_content（连带 content:null 清理与空骨架删除）；压缩历史始终保留。
// 返回被改写的项数。
func stripOpenAIInvalidEncryptedContentItems(reqBody map[string]any, invalid map[string]struct{}) int {
	if len(reqBody) == 0 || len(invalid) == 0 {
		return 0
	}
	reqBody = openAIEncryptedPayloadObject(reqBody)
	inputValue, has := reqBody["input"]
	if !has {
		return 0
	}
	counts := openAIEncryptedInputCounts(inputValue)
	stripped := 0
	degradedCompaction := false
	stripItem := func(item any) (next any, changed bool, keep bool) {
		inputItem, ok := item.(map[string]any)
		if !ok {
			return item, false, true
		}
		kind, _ := inputItem["type"].(string)
		if isOpenAICompactionItemKind(kind) {
			if enc, _ := inputItem["encrypted_content"].(string); enc != "" {
				if _, hit := invalid[openAICompactionLineageKey(enc)]; hit {
					degradedCompaction = true
					return degradeOpenAICompactionMap(inputItem), true, true
				}
			}
		}
		if stripOpenAIOptionalCipherFields(inputItem, invalid) {
			replaceOpenAIRejectedToolParts(inputItem, invalid)
			return inputItem, true, true
		}
		if replaceOpenAIRejectedToolParts(inputItem, invalid) {
			return item, true, true
		}
		if inputItem["type"] != "reasoning" {
			return item, false, true
		}
		encrypted, ok := inputItem["encrypted_content"].(string)
		if !ok || encrypted == "" {
			return item, false, true
		}
		if counts[encrypted] != 1 {
			return item, false, true
		}
		if _, hit := invalid[openAIEncryptedContentDigest(encrypted)]; !hit {
			return item, false, true
		}
		return sanitizeOpenAIRecoveryInputItem(item)
	}
	switch input := inputValue.(type) {
	case []any:
		filtered := input[:0]
		for _, item := range input {
			nextItem, changed, keep := stripItem(item)
			if changed {
				stripped++
			}
			if !keep {
				continue
			}
			filtered = append(filtered, nextItem)
		}
		if stripped == 0 {
			return 0
		}
		if len(filtered) == 0 {
			delete(reqBody, "input")
			return stripped
		}
		if degradedCompaction {
			hasPrev := strings.TrimSpace(firstNonEmptyString(reqBody["previous_response_id"])) != ""
			filtered, _ = reconcileOpenAIOrphanToolOutputsInSlice(filtered, hasPrev)
		}
		reqBody["input"] = filtered
		return stripped
	case map[string]any:
		nextItem, changed, keep := stripItem(input)
		if !changed {
			return 0
		}
		if !keep {
			delete(reqBody, "input")
			return 1
		}
		nextMap, ok := nextItem.(map[string]any)
		if !ok {
			return 0
		}
		reqBody["input"] = nextMap
		return 1
	default:
		return 0
	}
}

// openAIRawPayloadHasInvalidEncryptedContent 探测 raw payload 是否携带命中
// invalid 摘要的密文项；零命中的常态路径不做任何改写。payload 须遵守 replay
// 所有权不变式（零拷贝视图解析）。
func openAIRawPayloadHasInvalidEncryptedContent(payload []byte, invalid map[string]struct{}) bool {
	if len(payload) == 0 || len(invalid) == 0 {
		return false
	}
	input := openAIRequestPayloadView(payload).Get("input")
	if !input.Exists() {
		return false
	}
	hit := false
	if input.IsArray() {
		input.ForEach(func(_, item gjson.Result) bool {
			if openAIEncryptedRawItemMatches(item, invalid) {
				hit = true
				return false
			}
			return true
		})
		return hit
	}
	if input.IsObject() {
		return openAIEncryptedRawItemMatches(input, invalid)
	}
	return false
}

func openAIEncryptedRawItemMatches(item gjson.Result, invalid map[string]struct{}) bool {
	kind := item.Get("type").String()
	if isOpenAICompactionItemKind(kind) {
		encrypted := item.Get("encrypted_content")
		if encrypted.Type != gjson.String || encrypted.Str == "" {
			return false
		}
		_, matched := invalid[openAICompactionLineageKey(encrypted.Str)]
		return matched
	}
	if hasOpenAIOptionalCipher(item) {
		var decoded map[string]any
		if decodeOpenAIJSONUseNumber([]byte(item.Raw), &decoded) == nil {
			for _, key := range openAIOptionalCipherKeys(decoded) {
				if _, ok := invalid[key]; ok {
					return true
				}
			}
		}
	}
	if kind == "reasoning" {
		encrypted := item.Get("encrypted_content")
		if encrypted.Type != gjson.String || encrypted.Str == "" {
			return false
		}
		_, matched := invalid[openAIEncryptedContentDigest(encrypted.Str)]
		return matched
	}
	if !hasOpenAIEncryptedPart(item, openAIEncryptedPartsField(kind)) {
		return false
	}
	var decoded map[string]any
	if decodeOpenAIJSONUseNumber([]byte(item.Raw), &decoded) != nil {
		return false
	}
	field, parts := openAIEncryptedItemParts(decoded)
	for _, value := range parts {
		part, _ := value.(map[string]any)
		if part["type"] == "encrypted_content" {
			if _, matched := invalid[openAIEncryptedPartKey(field, part)]; matched {
				return true
			}
		}
	}
	return false
}

// stripOpenAIInvalidEncryptedContentFromReplayItems 对 replay 历史序列做同款
// 剥离。有改动时返回新头数组，命中项以重写后的新正文整体替换（遵守 replay
// 所有权不变式，原正文不被修改）；未命中时原样返回。
func stripOpenAIInvalidEncryptedContentFromReplayItems(items []json.RawMessage, invalid map[string]struct{}) ([]json.RawMessage, int) {
	return stripOpenAIInvalidEncryptedContentFromReplayItemsWithOrphans(items, invalid, false)
}

func stripOpenAIInvalidEncryptedContentFromReplayItemsWithOrphans(items []json.RawMessage, invalid map[string]struct{}, standaloneHistory bool) ([]json.RawMessage, int) {
	if len(items) == 0 || len(invalid) == 0 {
		return items, 0
	}
	hit := false
	for _, item := range items {
		if openAIEncryptedRawItemMatches(parseRawJSONView(item), invalid) {
			hit = true
			break
		}
	}
	if !hit {
		return items, 0
	}
	counts := map[string]int{}
	for _, item := range items {
		counts[gjson.GetBytes(item, "encrypted_content").String()]++
	}
	stripped := 0
	degradedCompaction := false
	next := make([]json.RawMessage, 0, len(items))
	for _, item := range items {
		var decoded map[string]any
		if err := decodeOpenAIJSONUseNumber(item, &decoded); err != nil {
			next = append(next, item)
			continue
		}
		dtype, _ := decoded["type"].(string)
		if isOpenAICompactionItemKind(dtype) {
			if enc, _ := decoded["encrypted_content"].(string); enc != "" {
				if _, matched := invalid[openAICompactionLineageKey(enc)]; matched {
					rebuilt, err := marshalOpenAIUpstreamJSON(degradeOpenAICompactionMap(decoded))
					if err == nil {
						next = append(next, json.RawMessage(rebuilt))
						stripped++
						degradedCompaction = true
						continue
					}
				}
			}
		}
		if stripOpenAIOptionalCipherFields(decoded, invalid) {
			replaceOpenAIRejectedToolParts(decoded, invalid)
			if raw, err := marshalOpenAIUpstreamJSON(decoded); err == nil {
				next = append(next, raw)
				stripped++
				continue
			}
		}
		if replaceOpenAIRejectedToolParts(decoded, invalid) {
			rebuilt, err := marshalOpenAIUpstreamJSON(decoded)
			if err == nil {
				next = append(next, json.RawMessage(rebuilt))
				stripped++
				continue
			}
		}
		if decoded["type"] != "reasoning" {
			next = append(next, item)
			continue
		}
		encrypted, ok := decoded["encrypted_content"].(string)
		if !ok || encrypted == "" {
			next = append(next, item)
			continue
		}
		if counts[encrypted] != 1 {
			next = append(next, item)
			continue
		}
		if _, matched := invalid[openAIEncryptedContentDigest(encrypted)]; !matched {
			next = append(next, item)
			continue
		}
		nextItem, changed, keep := sanitizeOpenAIRecoveryInputItem(decoded)
		if !changed {
			next = append(next, item)
			continue
		}
		stripped++
		if !keep {
			continue
		}
		rebuilt, err := marshalOpenAIUpstreamJSON(nextItem)
		if err != nil {
			next = append(next, item)
			stripped--
			continue
		}
		next = append(next, json.RawMessage(rebuilt))
	}
	if stripped == 0 {
		return items, 0
	}
	if degradedCompaction && standaloneHistory {
		next = reconcileOpenAIOrphanToolOutputsInRawItems(next)
	}
	return next, stripped
}

func openAICompactionHistorySurvives(input gjson.Result, invalid map[string]struct{}) bool {
	var hasCompactionKey bool
	for key := range invalid {
		if strings.HasPrefix(key, "cmp:") {
			hasCompactionKey = true
			break
		}
	}
	if !hasCompactionKey {
		return true
	}
	items := input.Array()
	if input.IsObject() {
		items = []gjson.Result{input}
	}
	matched := false
	for _, item := range items {
		if isOpenAICompactionItemKind(item.Get("type").String()) {
			ec := item.Get("encrypted_content")
			if _, ok := invalid[openAICompactionLineageKey(ec.Str)]; ok {
				if extractOpenAICompactionSummaryText(item.Get("summary").Value()) != "" {
					return true
				}
				matched = true
				continue
			}
			if (ec.Type == gjson.String && isStructurallyValidCompactionEncryptedContent(ec.Str)) ||
				extractOpenAICompactionSummaryText(item.Get("summary").Value()) != "" {
				return true
			}
			continue
		}
		if openAIEncryptedRetryContextItem(item) {
			return true
		}
	}
	return !matched
}

// stripOpenAIInvalidEncryptedContentRaw 是 raw JSON 版剥离：先零成本探测，命中
// 才解码改写重编码。返回改写后的 payload 与剥离项数；未命中时原样返回。
func stripOpenAIInvalidEncryptedContentRaw(payload []byte, invalid map[string]struct{}) ([]byte, int, error) {
	if !openAIRawPayloadHasInvalidEncryptedContent(payload, invalid) || !openAIEncryptedRequestInputUnambiguous(payload) || !openAICompactionHistorySurvives(openAIRequestPayloadView(payload).Get("input"), invalid) {
		return payload, 0, nil
	}
	// Checking the whole document still catches truncated body suffixes. Only
	// decode and replace input, leaving unrelated schemas and settings intact.
	if !json.Valid(payload) {
		var invalidPayload json.RawMessage
		return payload, 0, json.Unmarshal(payload, &invalidPayload)
	}
	path := openAIEncryptedRawInputPath(payload)
	var input any
	if err := decodeOpenAIJSONUseNumber([]byte(gjson.GetBytes(payload, path).Raw), &input); err != nil {
		return payload, 0, err
	}
	prevRespID := strings.TrimSpace(openAIRequestPayloadView(payload).Get("previous_response_id").String())
	decoded := map[string]any{"input": input, "previous_response_id": prevRespID}
	stripped := stripOpenAIInvalidEncryptedContentItems(decoded, invalid)
	if stripped == 0 {
		return payload, 0, nil
	}
	var rebuilt []byte
	var err error
	if updated, keep := decoded["input"]; keep {
		var raw []byte
		raw, err = marshalOpenAIUpstreamJSON(updated)
		if err == nil {
			rebuilt, err = sjson.SetRawBytes(payload, path, raw)
		}
	} else {
		rebuilt, err = sjson.DeleteBytes(payload, path)
	}
	if err != nil {
		return payload, 0, err
	}
	return rebuilt, stripped, nil
}

// markOpenAIWSInvalidEncryptedContentLineage 把本次被上游拒绝的密文摘要写入
// 会话 lineage。digests 须在剥离前收集。
func (s *OpenAIGatewayService) markOpenAIWSInvalidEncryptedContentLineage(groupID int64, sessionHash string, digests []string) {
	if s == nil || len(digests) == 0 || strings.TrimSpace(sessionHash) == "" {
		return
	}
	stateStore := s.getOpenAIWSStateStore()
	if stateStore == nil {
		return
	}
	ttl := s.openAIWSSessionStickyTTL()
	stateStore.MarkSessionInvalidEncryptedContent(groupID, sessionHash, digests, ttl)
	if s.cache != nil && isOpenAICompactionPlanAEnabled(groupID) {
		ctx, cancel := withOpenAIWSStateStoreRedisTimeout(context.Background())
		defer cancel()
		for _, key := range digests {
			if strings.HasPrefix(key, "cmp:") {
				_ = s.cache.SetSessionAccountID(ctx, groupID, rejectedCompactionKey(sessionHash, key), 1, ttl)
			}
		}
	}
}

// sessionInvalidEncryptedContentDigests 返回会话已知失效密文摘要；全局无记录
// 时（常态）零成本返回 nil。
func (s *OpenAIGatewayService) sessionInvalidEncryptedContentDigests(groupID int64, sessionHash string) map[string]struct{} {
	if s == nil || strings.TrimSpace(sessionHash) == "" {
		return nil
	}
	stateStore := s.getOpenAIWSStateStore()
	if stateStore == nil || !stateStore.HasAnySessionInvalidEncryptedContent() {
		return nil
	}
	return filterOpenAIPlanALineageDigests(groupID, stateStore.GetSessionInvalidEncryptedContentDigests(groupID, sessionHash))
}

// openAIWSLineageSessionHashFromContext 取 lineage 会话键：优先 ingress 循环
// 写入的会话哈希（与读取侧同键），否则按请求体派生。
func (s *OpenAIGatewayService) openAIWSLineageSessionHashFromContext(c *gin.Context, body []byte) string {
	if c != nil {
		if fromCtx := strings.TrimSpace(c.GetString(openAIWSIngressSessionHashContextKey)); fromCtx != "" {
			return fromCtx
		}
	}
	return s.GenerateSessionHash(c, body)
}

// markOpenAIWSInvalidEncryptedContentLineageFromPayload 在上游以
// invalid_encrypted_content 拒绝 payload 时记录其密文摘要并输出观测日志。
func (s *OpenAIGatewayService) markOpenAIWSInvalidEncryptedContentLineageFromPayload(
	c *gin.Context,
	payload []byte,
	logKey string,
	accountID int64,
	turn int,
	rejection []byte,
) {
	digests := openAIEncryptedRecoveryKeysForGroup(getOpenAIGroupIDFromContext(c), payload, rejection, true)
	if len(digests) == 0 {
		return
	}
	s.markOpenAIWSInvalidEncryptedContentLineage(
		getOpenAIGroupIDFromContext(c),
		openAIEncryptedLineageKey(c, accountID, s.openAIWSLineageSessionHashFromContext(c, payload)),
		digests,
	)
	logOpenAIWSModeInfo("%s account_id=%d turn=%d digests=%d", logKey, accountID, turn, len(digests))
}

// stripSessionInvalidEncryptedContentLogged 对 payload 执行会话失效密文剥离并
// 输出观测日志（logKey / logKey+"_skip"），返回（可能已替换的）payload 与剥离
// 项数；未命中或剥离失败时原样返回。
func (s *OpenAIGatewayService) stripSessionInvalidEncryptedContentLogged(
	payload []byte,
	invalid map[string]struct{},
	logKey string,
	accountID int64,
	turn int,
) ([]byte, int) {
	strippedPayload, strippedCount, stripErr := stripOpenAIInvalidEncryptedContentRaw(payload, invalid)
	if stripErr != nil {
		logOpenAIWSModeInfo(
			"%s_skip account_id=%d turn=%d reason=strip_error cause=%s",
			logKey,
			accountID,
			turn,
			truncateOpenAIWSLogValue(stripErr.Error(), openAIWSLogValueMaxLen),
		)
		return payload, 0
	}
	if strippedCount > 0 {
		logOpenAIWSModeInfo(
			"%s account_id=%d turn=%d stripped_items=%d",
			logKey,
			accountID,
			turn,
			strippedCount,
		)
	}
	return strippedPayload, strippedCount
}
