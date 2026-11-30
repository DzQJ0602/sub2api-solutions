package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

const openAIEncryptedErrorRedacted = "Upstream encrypted content error (details redacted)"

var openAIEncryptedRelayTrace = regexp.MustCompile(`^（traceid: [0-9a-fA-F]{32}）$`)

// A locator alone proves nothing. Only an explicit encryption rejection, this
// exact diagnostic and one safe matching item together allow recovery.
var openAIEncryptedLocator = regexp.MustCompile(`^The encrypted content ([A-Za-z0-9_-]{4})\.\.\.([A-Za-z0-9_-]{4}) could not be verified\. Reason: Encrypted content could not be decrypted or parsed\.$`)

const (
	openAIEncryptedErrorLimit    = 64 << 10
	openAIEncryptedEnvelopeLimit = 8 << 20
)

// The decoder checks the JSON syntax of each value, including fields we skip.
// Keep only its span in the original payload, without decoding a tools schema
// or retaining the decoder's reusable buffer.
type openAIEncryptedValueSize int

func (size *openAIEncryptedValueSize) UnmarshalJSON(raw []byte) error {
	*size = openAIEncryptedValueSize(len(raw))
	return nil
}

func openAIEncryptedObjectFields(raw []byte, wanted ...string) (map[string]json.RawMessage, bool) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if start, err := decoder.Token(); err != nil || start != json.Delim('{') {
		return nil, false
	}
	seen := make(map[string]bool)
	fields := make(map[string]json.RawMessage)
	for decoder.More() {
		token, err := decoder.Token()
		name, ok := token.(string)
		if err != nil || !ok || seen[name] {
			return nil, false
		}
		seen[name] = true
		var size openAIEncryptedValueSize
		if err := decoder.Decode(&size); err != nil {
			return nil, false
		}
		if slices.Contains(wanted, name) {
			end := decoder.InputOffset()
			fields[name] = raw[end-int64(size) : end]
		}
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim('}') {
		return nil, false
	}
	_, err := decoder.Token()
	return fields, err == io.EOF
}

func openAIEncryptedRejectionTarget(rejection []byte, envelopeFieldLimit int) []byte {
	if len(rejection) == 0 || len(rejection) > openAIEncryptedEnvelopeLimit {
		return nil
	}
	fields, ok := openAIEncryptedObjectFields(rejection, "response", "error", "code", "message", "type", "param")
	if !ok {
		return nil
	}
	target := fields["error"]
	if response := fields["response"]; len(response) > 0 && response[0] == '{' {
		nested, ok := openAIEncryptedObjectFields(response, "error")
		if !ok || (target != nil && nested["error"] != nil) {
			return nil
		}
		if nested["error"] != nil {
			target = nested["error"]
		}
	}
	if target != nil {
		if target[0] != '{' || fields["code"] != nil || fields["message"] != nil {
			return nil
		}
		for _, name := range []string{"type", "param"} {
			if value := fields[name]; value != nil && (len(value) > envelopeFieldLimit || !openAIEncryptedJSONUnambiguous(value)) {
				return nil
			}
		}
	} else {
		target = bytes.TrimSpace(rejection)
	}
	return target
}

func compactOpenAIEncryptedRejection(rejection []byte) []byte {
	target := openAIEncryptedRejectionTarget(rejection, openAIEncryptedEnvelopeLimit)
	if len(target) == 0 || len(target) > openAIEncryptedErrorLimit || !openAIEncryptedJSONUnambiguous(target) {
		return nil
	}
	// A flat projection can itself be passed back through this function from
	// stream context. Unknown fields cannot become a second error envelope.
	evidence, ok := openAIEncryptedObjectFields(target, "code", "message", "type", "param")
	if !ok {
		return nil
	}
	compact, err := marshalOpenAIUpstreamJSON(evidence)
	if err != nil || len(compact) > openAIEncryptedErrorLimit {
		return nil
	}
	return compact
}

func openAIEncryptedRequestInputUnambiguous(body []byte) bool {
	fields, ok := openAIEncryptedObjectFields(body, "type", "input", "response")
	if !ok {
		return false
	}
	if typ := fields["type"]; typ != nil {
		if !openAIEncryptedJSONUnambiguous(typ) {
			return false
		}
		kind := strings.ToLower(strings.TrimSpace(gjson.ParseBytes(typ).String()))
		if response := fields["response"]; strings.HasPrefix(kind, "response.") && len(response) > 0 && response[0] == '{' {
			fields, ok = openAIEncryptedObjectFields(response, "type", "input")
			if !ok || (fields["type"] != nil && !openAIEncryptedJSONUnambiguous(fields["type"])) {
				return false
			}
		}
	}
	return fields["input"] == nil || openAIEncryptedJSONUnambiguous(fields["input"])
}

func openAIEncryptedRejectionFields(rejection []byte) (string, string) {
	return openAIEncryptedDiagnosticFields(compactOpenAIEncryptedRejection(rejection))
}

// HTTP status classification uses only the diagnostic fields. Extra error
// metadata can exceed the evidence budget for replay and lineage.
func openAIEncryptedHTTPRejectionFields(body []byte) (string, string) {
	target := openAIEncryptedRejectionTarget(body, openAIEncryptedErrorLimit)
	fields, ok := openAIEncryptedObjectFields(target, "code", "message", "type", "param")
	if !ok {
		return "", ""
	}
	for _, name := range []string{"code", "type", "param"} {
		if field := fields[name]; field != nil && (len(field) > openAIEncryptedErrorLimit || !openAIEncryptedJSONUnambiguous(field)) {
			return "", ""
		}
	}
	message := fields["message"]
	if message != nil && message[0] != '"' && !bytes.Equal(message, []byte("null")) {
		return "", ""
	}
	code := gjson.ParseBytes(fields["code"])
	if code.Type == gjson.String && strings.EqualFold(strings.TrimSpace(code.Str), "invalid_encrypted_content") {
		return code.Str, ""
	}
	if message != nil && (len(message) > openAIEncryptedErrorLimit || !openAIEncryptedJSONUnambiguous(message)) {
		return "", ""
	}
	evidence, err := marshalOpenAIUpstreamJSON(fields)
	if err != nil {
		return "", ""
	}
	return openAIEncryptedDiagnosticFields(evidence)
}

func openAIEncryptedDiagnosticFields(evidence []byte) (string, string) {
	if len(evidence) == 0 {
		return "", ""
	}
	root := gjson.ParseBytes(evidence)
	// Some relays encode one structured error inside error.message. Only
	// unwrap a code-less invalid_request_error envelope, never arbitrary text
	// or a conflicting explicit code. Validate inner keys separately too.
	if root.Get("code").Type == gjson.Null && root.Get("type").String() == "invalid_request_error" {
		message := root.Get("message")
		if message.Type != gjson.String || !strings.HasPrefix(message.String(), "{") ||
			(root.Get("param").Exists() && root.Get("param").Type != gjson.Null) {
			return "", ""
		}
		decoder := json.NewDecoder(strings.NewReader(message.String()))
		var inner json.RawMessage
		if err := decoder.Decode(&inner); err != nil || !openAIEncryptedJSONUnambiguous(inner) {
			return "", ""
		}
		suffix := strings.TrimSpace(message.String()[decoder.InputOffset():])
		if suffix != "" && !openAIEncryptedRelayTrace.MatchString(suffix) {
			return "", ""
		}
		envelope := gjson.ParseBytes(inner)
		if !envelope.Get("error").IsObject() || envelope.Get("response").Exists() ||
			envelope.Get("code").Exists() || envelope.Get("message").Exists() {
			return "", ""
		}
		root = envelope.Get("error") // One layer only; nested wrappers stay invalid.
	}
	if root.Get("code").Type != gjson.String || (root.Get("message").Exists() && root.Get("message").Type != gjson.String) {
		return "", ""
	}
	return root.Get("code").String(), root.Get("message").String()
}

// Only called on a rejection, never on the successful request hot path.
func openAIRejectedEncryptedDigests(body, rejection []byte) []string {
	return openAIEncryptedRecoveryKeys(body, rejection, false)
}

// A tool diagnostic identifies tool output blocks, or message content blocks
// when the attempt has no encrypted tool output. Reasoning uses separate keys.
func openAIEncryptedRecoveryKeys(body, rejection []byte, includeToolOutputs bool) []string {
	return openAIEncryptedRecoveryKeysForGroup(0, body, rejection, includeToolOutputs)
}

func openAIEncryptedRecoveryKeysForGroup(groupID int64, body, rejection []byte, includeToolOutputs bool) []string {
	code, message := openAIEncryptedRejectionFields(rejection)
	if !isOpenAIInvalidEncryptedContentError(code, message) ||
		strings.TrimSpace(message) == openAIEncryptedErrorRedacted ||
		!openAIEncryptedRequestInputUnambiguous(body) {
		return nil
	}
	if itemKeys := openAICompactionPlanAItemIDRecoveryKeys(groupID, body, message); len(itemKeys) > 0 {
		return itemKeys
	}
	lower := strings.ToLower(strings.TrimSpace(message))
	if strings.Contains(lower, "encrypted function output") || strings.Contains(lower, "function output content") {
		if includeToolOutputs && isOpenAIEncryptedToolDiagnostic(code, lower) {
			return openAIEncryptedToolOutputKeys(body)
		}
		return nil
	}
	match := openAIEncryptedLocator.FindStringSubmatch(message)
	// Preserve the legacy single-item generic-code recovery. If a locator is
	// present but malformed, do not silently fall back to that policy.
	genericDiagnostic := message == "The encrypted content could not be verified" ||
		message == "The encrypted content could not be verified." ||
		message == "The encrypted content could not be verified. Reason: Encrypted content could not be decrypted or parsed."
	if len(match) == 0 && !genericDiagnostic && (strings.Contains(message, "...") || strings.ContainsAny(message, "…\r\n") ||
		strings.Contains(strings.ToLower(message), "the encrypted content") || strings.EqualFold(strings.TrimSpace(code), "thinking_signature_invalid")) {
		return nil
	}
	input := openAIRequestPayloadView(body).Get("input")
	var candidates []string
	unsafe := false
	ids := map[string]bool{}
	visit := func(item gjson.Result) {
		if !item.IsObject() {
			unsafe = true
			return
		}
		kind := strings.TrimSpace(item.Get("type").String())
		if kind == "compaction" || kind == "compaction_summary" || kind == "agent_message" ||
			(len(match) == 0 && hasOpenAIEncryptedPart(item, openAIEncryptedPartsField(kind))) {
			unsafe = true
		}
		if id := item.Get("id").String(); id != "" {
			if ids[id] {
				unsafe = true
			}
			ids[id] = true
		}
		e := item.Get("encrypted_content")
		if !e.Exists() || e.Type == gjson.Null {
			return
		}
		if e.Type != gjson.String || e.String() == "" || kind != "reasoning" {
			unsafe = true
			return
		}
		candidates = append(candidates, e.String())
	}
	if input.IsArray() {
		input.ForEach(func(_, item gjson.Result) bool { visit(item); return true })
	} else if input.IsObject() {
		visit(input)
	}
	if unsafe {
		return nil
	}
	if len(match) == 0 {
		if len(candidates) == 1 {
			return []string{openAIEncryptedContentDigest(candidates[0])}
		}
		return nil
	}
	found := ""
	count := 0
	for _, candidate := range candidates {
		if len(candidate) > 8 && strings.HasPrefix(candidate, match[1]) && strings.HasSuffix(candidate, match[2]) {
			count++
			found = candidate
		}
	}
	if count != 1 {
		return nil
	}
	return []string{openAIEncryptedContentDigest(found)}
}

func isOpenAIEncryptedToolDiagnostic(code, message string) bool {
	return code == "invalid_encrypted_content" && strings.EqualFold(strings.TrimSuffix(strings.TrimSpace(message), "."), "Encrypted function output content could not be decrypted or decoded")
}

func openAIEncryptedDigestSet(digests []string) map[string]struct{} {
	invalid := make(map[string]struct{}, len(digests))
	for _, digest := range digests {
		invalid[digest] = struct{}{}
	}
	return invalid
}

// Version the namespace: pre-fix session-wide entries do not prove an error on
// this account. Group remains the outer state-store scope.
func openAIEncryptedLineageKey(c *gin.Context, accountID int64, sessionHash string) string {
	if sessionHash == "" {
		return ""
	}
	return fmt.Sprintf("encrypted:v2:%d:%d:%s", getAPIKeyIDFromContext(c), accountID, sessionHash)
}

// Keep raw error evidence only for this attempt, out of returned error strings
// and production logs. The bool API is retained for legacy stream call sites.
const openAIStreamEncryptedRejectionContextKey = "openai_stream_encrypted_rejection"

func openAIStreamEncryptedRejection(c *gin.Context) []byte {
	if c == nil {
		return nil
	}
	value, _ := c.Get(openAIStreamEncryptedRejectionContextKey)
	payload, _ := value.([]byte)
	return payload
}

func openAIEncryptedAttemptBody(body map[string]any) []byte {
	payload, _ := json.Marshal(body)
	return payload
}

// Duplicate JSON keys make parser agreement unsafe (including duplicate error
// codes and encrypted_content fields). Bound recursion on untrusted errors.
func openAIEncryptedJSONUnambiguous(payload []byte) bool {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	var value func(int) bool
	value = func(depth int) bool {
		if depth > 128 {
			return false
		}
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		delimiter, ok := token.(json.Delim)
		if !ok {
			return true
		}
		switch delimiter {
		case '{':
			keys := map[string]bool{}
			for decoder.More() {
				key, err := decoder.Token()
				if err != nil {
					return false
				}
				name, ok := key.(string)
				if !ok || keys[name] {
					return false
				}
				keys[name] = true
				if !value(depth + 1) {
					return false
				}
			}
			end, err := decoder.Token()
			return err == nil && end == json.Delim('}')
		case '[':
			for decoder.More() {
				if !value(depth + 1) {
					return false
				}
			}
			end, err := decoder.Token()
			return err == nil && end == json.Delim(']')
		default:
			return false
		}
	}
	if !value(0) {
		return false
	}
	_, err := decoder.Token()
	return err == io.EOF
}

func redactOpenAIEncryptedDiagnostic(message string) string {
	lower := strings.ToLower(message)
	if strings.Contains(lower, "encrypted content") || strings.Contains(lower, `"encrypted_content"`) || strings.Contains(lower, "invalid_encrypted_content") || strings.Contains(lower, "thinking_signature_invalid") {
		return openAIEncryptedErrorRedacted
	}

	if strings.HasPrefix(strings.TrimSpace(message), "{") && gjson.Valid(message) {
		for _, path := range []string{"error.message", "response.error.message", "message", "error.code", "response.error.code", "code"} {
			decoded := gjson.Get(message, path).String()
			if decoded != "" && decoded != message && redactOpenAIEncryptedDiagnostic(decoded) != decoded {
				return openAIEncryptedErrorRedacted
			}
		}
	}
	return message
}

func openAIEncryptedInputCounts(input any) map[string]int {
	counts := map[string]int{}
	visit := func(item any) {
		if item, ok := item.(map[string]any); ok {
			if encrypted, ok := item["encrypted_content"].(string); ok {
				counts[encrypted]++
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
	return counts
}

// Log redaction is deliberately broader than recovery classification: malformed
// diagnostics can contain ciphertext too, without being safe recovery evidence.
func openAIEncryptedErrorCode(code string) bool {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "invalid_encrypted_content", "thinking_signature_invalid":
		return true
	default:
		return false
	}
}

// Optional ciphertext fields can coexist with decoded arguments and output.
// Keep the parent object and remove only the field identified by its digest.
func openAIOptionalCipherFields(item map[string]any, visit func(map[string]any, string, string)) {
	kind, _ := item["type"].(string)
	field := "encrypted_content"
	switch kind {
	case "message", "agent_message", "custom_tool_call", "function_call_output":
	case "function_call":
		field = "encrypted_function_args"
	default:
		return
	}
	see := func(parent map[string]any, field string) {
		v := parent[field]
		var payload string
		switch value := v.(type) {
		case string:
			payload = value
		case []any:
			if len(value) > 0 {
				raw, err := json.Marshal(value)
				if err == nil {
					payload = string(raw)
				}
			}
		case map[string]any:
			if len(value) > 0 {
				raw, err := json.Marshal(value)
				if err == nil {
					payload = string(raw)
				}
			}
		}
		if payload != "" {
			visit(parent, field, openAITopEncryptedLineageKey(payload))
		}
	}
	see(item, field)
	if kind == "function_call_output" {
		if obj, ok := item["output"].(map[string]any); ok && obj["type"] == nil {
			see(obj, "encrypted_content")
		}
	}
}

func openAIOptionalCipherKeys(item map[string]any) []string {
	var keys []string
	openAIOptionalCipherFields(item, func(_ map[string]any, _ string, key string) { keys = append(keys, key) })
	return keys
}

func stripOpenAIOptionalCipherFields(item map[string]any, invalid map[string]struct{}) bool {
	changed := false
	openAIOptionalCipherFields(item, func(parent map[string]any, field, key string) {
		if _, ok := invalid[key]; invalid != nil && !ok {
			return
		}
		if field == "encrypted_content" && item["type"] == "agent_message" {
			stripTopEncryptedOnNonReasoningMap(item)
		} else {
			delete(parent, field)
		}
		changed = true
	})
	return changed
}

func hasOpenAIOptionalCipher(item gjson.Result) bool {
	switch item.Get("type").String() {
	case "function_call":
		v := item.Get("encrypted_function_args")
		return openAIStringFieldNonEmpty(v) || (v.IsArray() && v.Get("0").Exists()) || (v.IsObject() && len(v.Map()) > 0)
	case "function_call_output":
		if obj := item.Get("output"); obj.IsObject() && !obj.Get("type").Exists() && openAIStringFieldNonEmpty(obj.Get("encrypted_content")) {
			return true
		}
		fallthrough
	case "message", "agent_message", "custom_tool_call":
		return openAIStringFieldNonEmpty(item.Get("encrypted_content"))
	}
	return false
}
