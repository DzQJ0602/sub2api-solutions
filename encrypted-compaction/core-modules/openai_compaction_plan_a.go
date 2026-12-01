package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const (
	openAICompactionPlanAGroupsEnv = "OPENAI_COMPACTION_PLAN_A_GROUPS"
	openAICompactionPlaceholder    = "[Earlier compacted conversation checkpoint omitted after upstream account switch; continue seamlessly using the remaining conversation history.]"
)

var (
	openAICompactionPlanATestSpec atomic.Pointer[string]
	openAIEncryptedItemIDLocator  = regexp.MustCompile(`(?i)^The encrypted content for item ([A-Za-z0-9_.:-]+) could not be verified(?:\. Reason: (?:encrypted content hydration failed: )?Encrypted content could not be decrypted or parsed\.?)?$`)
)

func setOpenAICompactionPlanAGroupsForTest(spec string) func() {
	s := spec
	prev := openAICompactionPlanATestSpec.Swap(&s)
	return func() {
		openAICompactionPlanATestSpec.Store(prev)
	}
}

func currentOpenAICompactionPlanASpec() string {
	if override := openAICompactionPlanATestSpec.Load(); override != nil {
		return strings.TrimSpace(*override)
	}
	return strings.TrimSpace(os.Getenv(openAICompactionPlanAGroupsEnv))
}

func isOpenAICompactionPlanAEnabledPtr(groupID *int64) bool {
	var id int64
	if groupID != nil {
		id = *groupID
	}
	return isOpenAICompactionPlanAEnabled(id)
}

func isOpenAICompactionPlanAEnabled(groupID int64) bool {
	spec := strings.ToLower(currentOpenAICompactionPlanASpec())
	switch spec {
	case "", "0", "false", "off", "disabled", "none":
		return false
	case "*", "all", "true", "1", "on", "enabled":
		return true
	}
	if groupID <= 0 {
		return false
	}
	for _, token := range strings.Split(spec, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			continue
		}
		if token == "*" || token == "all" {
			return true
		}
		if id, err := strconv.ParseInt(token, 10, 64); err == nil && id == groupID {
			return true
		}
	}
	return false
}

func logOpenAICompactionPlanA(event string, groupID, accountID int64, items int) {
	logger.LegacyPrintf(
		"service.openai_gateway",
		"[OpenAICompactionPlanA] event=%s group_id=%d account_id=%d items=%d",
		event, groupID, accountID, items,
	)
}

func logOpenAICompactionPlanAWithDigests(event string, groupID, accountID int64, items int, kept, degraded []string) {
	logger.LegacyPrintf(
		"service.openai_gateway",
		"[OpenAICompactionPlanA] event=%s group_id=%d account_id=%d items=%d kept_digests=%s degraded_digests=%s",
		event, groupID, accountID, items, strings.Join(kept, ","), strings.Join(degraded, ","),
	)
}

func isOpenAICompactionItemKind(kind string) bool {
	switch strings.TrimSpace(kind) {
	case "compaction", "compaction_summary":
		return true
	default:
		return false
	}
}

func isOpenAIProprietaryCompactionCiphertext(encrypted string) bool {
	return encrypted != "" && !isNativeOpenAIFernetCompactionCiphertext(encrypted)
}

func openAICompactionLineageKey(encrypted string) string {
	return "cmp:" + openAIEncryptedContentDigest(encrypted)
}

func openAITopEncryptedLineageKey(encrypted string) string {
	return "top:" + openAIEncryptedContentDigest(encrypted)
}

func filterOpenAIPlanALineageDigests(groupID int64, digests map[string]struct{}) map[string]struct{} {
	if len(digests) == 0 || isOpenAICompactionPlanAEnabled(groupID) {
		return digests
	}
	hasPlanAKey := false
	for k := range digests {
		if strings.HasPrefix(k, "cmp:") || strings.HasPrefix(k, "top:") {
			hasPlanAKey = true
			break
		}
	}
	if !hasPlanAKey {
		return digests
	}
	filtered := make(map[string]struct{}, len(digests))
	for k := range digests {
		if !strings.HasPrefix(k, "cmp:") && !strings.HasPrefix(k, "top:") {
			filtered[k] = struct{}{}
		}
	}
	return filtered
}

func extractOpenAICompactionSummaryText(summary any) string {
	var parts []string
	switch v := summary.(type) {
	case string:
		if s := strings.TrimSpace(v); s != "" {
			parts = append(parts, s)
		}
	case []any:
		for _, raw := range v {
			switch elem := raw.(type) {
			case string:
				if s := strings.TrimSpace(elem); s != "" {
					parts = append(parts, s)
				}
			case map[string]any:
				if s, _ := elem["text"].(string); strings.TrimSpace(s) != "" {
					parts = append(parts, strings.TrimSpace(s))
				}
			}
		}
	}
	return strings.Join(parts, "\n")
}

func degradeOpenAICompactionMap(item map[string]any) map[string]any {
	text := openAICompactionPlaceholder
	if item != nil {
		if summary := extractOpenAICompactionSummaryText(item["summary"]); summary != "" {
			text = "[Earlier compacted conversation summary:\n" + summary + "]"
		}
	}
	return map[string]any{
		"type": "message",
		"role": "user",
		"content": []any{
			map[string]any{
				"type": "input_text",
				"text": text,
			},
		},
	}
}

func extractOpenAIToolOutputPlaintext(output any) string {
	switch v := output.(type) {
	case string:
		if strings.TrimSpace(v) != "" {
			return v
		}
	case []any:
		var chunks []string
		for _, elem := range v {
			if m, ok := elem.(map[string]any); ok {
				if m["type"] == "encrypted_content" {
					chunks = append(chunks, openAIEncryptedToolPlaceholder)
					continue
				}
				if s, _ := m["text"].(string); s != "" {
					chunks = append(chunks, s)
					continue
				}
			}
			if raw, err := marshalOpenAIUpstreamJSON(elem); err == nil && len(raw) > 0 {
				chunks = append(chunks, string(raw))
			}
		}
		if len(chunks) > 0 {
			return strings.Join(chunks, "\n")
		}
	case map[string]any:
		if v["type"] == "encrypted_content" {
			return openAIEncryptedToolPlaceholder
		}
		if s, _ := v["text"].(string); s != "" {
			return s
		}
		if raw, err := marshalOpenAIUpstreamJSON(v); err == nil && len(raw) > 0 {
			return string(raw)
		}
	}
	return "(empty)"
}

func buildDegradedOrphanToolOutputMap(item map[string]any, callID string) map[string]any {
	label := callID
	if label == "" {
		label = "unpaired"
	}
	return map[string]any{
		"type": "message",
		"role": "user",
		"content": []any{
			map[string]any{
				"type": "input_text",
				"text": fmt.Sprintf("[Earlier tool output (%s)]:\n%s", label, extractOpenAIToolOutputPlaintext(item["output"])),
			},
		},
	}
}

func reconcileOpenAIOrphanToolOutputsInSlice(items []any, hasPreviousResponseID bool) ([]any, int) {
	if len(items) == 0 || hasPreviousResponseID {
		return items, 0
	}
	toolCallIDs := make(map[string]struct{}, len(items))
	referenceIDs := make(map[string]struct{}, len(items))
	for _, rawItem := range items {
		item, ok := rawItem.(map[string]any)
		if !ok {
			continue
		}
		itemType := strings.TrimSpace(firstNonEmptyString(item["type"]))
		if itemType == "item_reference" {
			if id := strings.TrimSpace(firstNonEmptyString(item["id"])); id != "" {
				referenceIDs[id] = struct{}{}
			}
			continue
		}
		if isCodexToolCallContextItemType(itemType) {
			if id := strings.TrimSpace(firstNonEmptyString(item["call_id"], item["id"])); id != "" {
				toolCallIDs[id] = struct{}{}
			}
		}
	}
	reconciled := 0
	out := make([]any, 0, len(items))
	for _, rawItem := range items {
		item, ok := rawItem.(map[string]any)
		if !ok || !isCodexToolCallOutputItemType(strings.TrimSpace(firstNonEmptyString(item["type"]))) {
			out = append(out, rawItem)
			continue
		}
		callID := strings.TrimSpace(firstNonEmptyString(item["call_id"]))
		if callID == "" && strings.TrimSpace(firstNonEmptyString(item["type"])) == "function_call_output" &&
			strings.TrimSpace(firstNonEmptyString(item["name"])) != "" {
			out = append(out, rawItem)
			continue
		}
		_, hasCall := toolCallIDs[callID]
		_, hasRef := referenceIDs[callID]
		if callID != "" && (hasCall || hasRef) {
			out = append(out, rawItem)
			continue
		}
		out = append(out, buildDegradedOrphanToolOutputMap(item, callID))
		reconciled++
	}
	return out, reconciled
}

func openAIWSRawHasPreviousResponseID(payload []byte) bool {
	if len(payload) == 0 {
		return false
	}
	if strings.TrimSpace(openAIWSPayloadStringFromRaw(payload, "previous_response_id")) != "" {
		return true
	}
	return strings.TrimSpace(openAIRequestPayloadView(payload).Get("previous_response_id").String()) != ""
}

func nextOpenAIWSReplayStandalone(prevExists, prevStandalone, nextExists, mergedWithPrev, currentHasPrev bool) bool {
	if !nextExists {
		return false
	}
	if mergedWithPrev && prevExists {
		return prevStandalone
	}
	return !currentHasPrev
}

func reconcileOpenAIOrphanToolOutputsInRawItems(items []json.RawMessage) []json.RawMessage {
	if len(items) == 0 {
		return items
	}
	toolCallIDs := make(map[string]struct{}, len(items))
	referenceIDs := make(map[string]struct{}, len(items))
	for _, rawItem := range items {
		v := parseRawJSONView(rawItem)
		if !v.IsObject() {
			continue
		}
		itemType := strings.TrimSpace(v.Get("type").String())
		if itemType == "item_reference" {
			if id := strings.TrimSpace(v.Get("id").String()); id != "" {
				referenceIDs[id] = struct{}{}
			}
			continue
		}
		if isCodexToolCallContextItemType(itemType) {
			id := strings.TrimSpace(v.Get("call_id").String())
			if id == "" {
				id = strings.TrimSpace(v.Get("id").String())
			}
			if id != "" {
				toolCallIDs[id] = struct{}{}
			}
		}
	}
	out := make([]json.RawMessage, 0, len(items))
	for _, rawItem := range items {
		v := parseRawJSONView(rawItem)
		if !v.IsObject() || !isCodexToolCallOutputItemType(strings.TrimSpace(v.Get("type").String())) {
			out = append(out, rawItem)
			continue
		}
		callID := strings.TrimSpace(v.Get("call_id").String())
		if callID == "" && strings.TrimSpace(v.Get("type").String()) == "function_call_output" &&
			strings.TrimSpace(v.Get("name").String()) != "" {
			out = append(out, rawItem)
			continue
		}
		_, hasCall := toolCallIDs[callID]
		_, hasRef := referenceIDs[callID]
		if callID != "" && (hasCall || hasRef) {
			out = append(out, rawItem)
			continue
		}
		var decoded map[string]any
		if err := decodeOpenAIJSONUseNumber(rawItem, &decoded); err != nil {
			out = append(out, rawItem)
			continue
		}
		rebuilt, err := marshalOpenAIUpstreamJSON(buildDegradedOrphanToolOutputMap(decoded, callID))
		if err != nil {
			out = append(out, rawItem)
			continue
		}
		out = append(out, json.RawMessage(rebuilt))
	}
	return out
}

func stripTopEncryptedOnNonReasoningMap(item map[string]any) bool {
	if item == nil {
		return false
	}
	kind := strings.TrimSpace(firstNonEmptyString(item["type"]))
	switch kind {
	case "agent_message":
		enc, ok := item["encrypted_content"].(string)
		if !ok || enc == "" {
			return false
		}
		delete(item, "encrypted_content")
		markerTextType := "input_text"
		if item["role"] == "assistant" {
			markerTextType = "output_text"
		}
		marker := map[string]any{"type": markerTextType, "text": openAIEncryptedToolPlaceholder}
		switch content := item["content"].(type) {
		case []any:
			if len(content) == 0 {
				item["content"] = []any{marker}
			}
		case string:
			if strings.TrimSpace(content) == "" {
				item["content"] = []any{marker}
			}
		default:
			item["content"] = []any{marker}
		}
		return true
	case "custom_tool_call":
		enc, ok := item["encrypted_content"].(string)
		if !ok || enc == "" {
			return false
		}
		delete(item, "encrypted_content")
		return true
	default:
		return false
	}
}

func openAICompactionPlanAItemIDRecoveryKeys(groupID int64, body []byte, message string) []string {
	if !isOpenAICompactionPlanAEnabled(groupID) {
		return nil
	}
	m := openAIEncryptedItemIDLocator.FindStringSubmatch(strings.TrimSpace(message))
	if len(m) != 2 || strings.TrimSpace(m[1]) == "" {
		return nil
	}
	targetID := strings.TrimSpace(m[1])
	input := openAIRequestPayloadView(body).Get("input")
	if !input.Exists() {
		return nil
	}
	seenIDs := map[string]bool{}
	duplicateID := false
	var matchedItem gjson.Result
	matchCount := 0
	visit := func(item gjson.Result) {
		if !item.IsObject() {
			return
		}
		id := strings.TrimSpace(item.Get("id").String())
		if id == "" {
			return
		}
		if seenIDs[id] {
			if id == targetID {
				duplicateID = true
			}
			return
		}
		seenIDs[id] = true
		if id == targetID {
			matchedItem = item
			matchCount++
		}
	}
	if input.IsArray() {
		input.ForEach(func(_, item gjson.Result) bool { visit(item); return true })
	} else if input.IsObject() {
		visit(input)
	}
	if duplicateID || matchCount != 1 {
		return nil
	}
	kind := strings.TrimSpace(matchedItem.Get("type").String())
	enc := matchedItem.Get("encrypted_content")
	if isOpenAICompactionItemKind(kind) && enc.Type == gjson.String && enc.Str != "" {
		return []string{openAICompactionLineageKey(enc.Str)}
	}
	if kind == "reasoning" && enc.Type == gjson.String && enc.Str != "" {
		return []string{openAIEncryptedContentDigest(enc.Str)}
	}
	if hasOpenAIOptionalCipher(matchedItem) {
		var decoded map[string]any
		if decodeOpenAIJSONUseNumber([]byte(matchedItem.Raw), &decoded) == nil {
			return openAIOptionalCipherKeys(decoded)
		}
	}
	if hasOpenAIEncryptedPart(matchedItem, openAIEncryptedPartsField(kind)) {
		var decoded map[string]any
		if decodeOpenAIJSONUseNumber([]byte(matchedItem.Raw), &decoded) == nil {
			field, parts := openAIEncryptedItemParts(decoded)
			var keys []string
			for _, v := range parts {
				if part, _ := v.(map[string]any); part["type"] == "encrypted_content" {
					if k := openAIEncryptedPartKey(field, part); k != "" {
						keys = append(keys, k)
					}
				}
			}
			return keys
		}
	}
	return nil
}

func degradeAllOpenAICompactionsInBody(body []byte) ([]byte, []string, int) {
	return degradeFilteredOpenAICompactionsInBody(body, nil)
}

func degradeProprietaryOpenAICompactionsInBody(body []byte) ([]byte, []string, int) {
	return degradeFilteredOpenAICompactionsInBody(body, isOpenAIProprietaryCompactionCiphertext)
}

func degradePreflightOpenAICompactionsInBody(body []byte, matchItem func(gjson.Result) bool) ([]byte, int) {
	if !json.Valid(body) || !openAIEncryptedRequestInputUnambiguous(body) {
		return nil, 0
	}
	path := openAIEncryptedRawInputPath(body)
	input := gjson.GetBytes(body, path)
	if !input.IsArray() && !input.IsObject() {
		return nil, 0
	}
	items := input.Array()
	if input.IsObject() {
		items = []gjson.Result{input}
	}
	next := make([]json.RawMessage, 0, len(items))
	degradedCount := 0
	hasHistory := false
	for _, item := range items {
		if !item.IsObject() || !isOpenAICompactionItemKind(item.Get("type").String()) || (matchItem != nil && !matchItem(item)) {
			hasHistory = hasHistory || openAIEncryptedRetryContextItem(item)
			next = append(next, json.RawMessage(item.Raw))
			continue
		}
		var m map[string]any
		if decodeOpenAIJSONUseNumber([]byte(item.Raw), &m) != nil {
			return nil, 0
		}
		hasHistory = hasHistory || extractOpenAICompactionSummaryText(m["summary"]) != ""
		replacement, err := marshalOpenAIUpstreamJSON(degradeOpenAICompactionMap(m))
		if err != nil {
			return nil, 0
		}
		next = append(next, replacement)
		degradedCount++
	}
	if !hasHistory || degradedCount == 0 {
		return nil, 0
	}
	var raw []byte
	if input.IsObject() {
		raw = next[0]
	} else {
		if !openAIWSRawHasPreviousResponseID(body) {
			next = reconcileOpenAIOrphanToolOutputsInRawItems(next)
		}
		var joined bytes.Buffer
		joined.WriteByte('[')
		for i, item := range next {
			if i > 0 {
				joined.WriteByte(',')
			}
			joined.Write(item)
		}
		joined.WriteByte(']')
		raw = joined.Bytes()
	}
	rebuilt, err := sjson.SetRawBytes(body, path, raw)
	if err != nil {
		return nil, 0
	}
	return rebuilt, degradedCount
}

func degradeFilteredOpenAICompactionsInBody(body []byte, matchEnc func(string) bool) ([]byte, []string, int) {
	if !json.Valid(body) || !openAIEncryptedRequestInputUnambiguous(body) {
		return nil, nil, 0
	}
	path := openAIEncryptedRawInputPath(body)
	input := gjson.GetBytes(body, path)
	if !input.IsArray() && !input.IsObject() {
		return nil, nil, 0
	}
	items := input.Array()
	if input.IsObject() {
		items = []gjson.Result{input}
	}
	next := make([]json.RawMessage, 0, len(items))
	var keys []string
	hasHistory := false
	for _, item := range items {
		ec := item.Get("encrypted_content")
		if !isOpenAICompactionItemKind(item.Get("type").String()) || ec.Type != gjson.String || !isStructurallyValidCompactionEncryptedContent(ec.Str) || (matchEnc != nil && !matchEnc(ec.Str)) {
			if isOpenAICompactionItemKind(item.Get("type").String()) {
				hasHistory = hasHistory || (ec.Type == gjson.String && isStructurallyValidCompactionEncryptedContent(ec.Str)) || extractOpenAICompactionSummaryText(item.Get("summary").Value()) != ""
			} else {
				hasHistory = hasHistory || openAIEncryptedRetryContextItem(item)
			}
			next = append(next, json.RawMessage(item.Raw))
			continue
		}
		var m map[string]any
		if decodeOpenAIJSONUseNumber([]byte(item.Raw), &m) != nil {
			return nil, nil, 0
		}
		hasHistory = hasHistory || extractOpenAICompactionSummaryText(m["summary"]) != ""
		replacement, err := marshalOpenAIUpstreamJSON(degradeOpenAICompactionMap(m))
		if err != nil {
			return nil, nil, 0
		}
		next = append(next, replacement)
		keys = append(keys, openAICompactionLineageKey(ec.Str))
	}
	if !hasHistory || len(keys) == 0 {
		return nil, nil, 0
	}
	var raw []byte
	if input.IsObject() {
		raw = next[0]
	} else {
		if !openAIWSRawHasPreviousResponseID(body) {
			next = reconcileOpenAIOrphanToolOutputsInRawItems(next)
		}
		var joined bytes.Buffer
		joined.WriteByte('[')
		for i, item := range next {
			if i > 0 {
				joined.WriteByte(',')
			}
			joined.Write(item)
		}
		joined.WriteByte(']')
		raw = joined.Bytes()
	}
	rebuilt, err := sjson.SetRawBytes(body, path, raw)
	if err != nil {
		return nil, nil, 0
	}
	return rebuilt, keys, len(keys)
}

func isOpenAIGenericUnlocatedEncryptedMessage(message string) bool {
	trimmed := strings.TrimSpace(message)
	if trimmed == openAIEncryptedErrorRedacted {
		return true
	}
	switch trimmed {
	case "The encrypted content could not be verified",
		"The encrypted content could not be verified.",
		"The encrypted content could not be verified. Reason: Encrypted content could not be decrypted or parsed.",
		"Encrypted content could not be verified",
		"Encrypted content could not be verified.":
		return true
	default:
		return false
	}
}

func newOpenAIEncryptedAttemptRetryForGroup(groupID int64, body, rejection []byte) *openAIEncryptedAttemptRetry {
	if !isOpenAICompactionPlanAEnabled(groupID) {
		return newOpenAIEncryptedAttemptRetry(body, rejection)
	}
	if openAIEncryptedRejectionHasOutputUsage(rejection) {
		return nil
	}
	keys := openAIEncryptedRecoveryKeysForGroup(groupID, body, rejection, true)
	if len(keys) > 0 {
		updated := openAIEncryptedRetryBody(body, keys)
		if updated == nil {
			return nil
		}
		hasCmp := false
		for _, k := range keys {
			if strings.HasPrefix(k, "cmp:") {
				hasCmp = true
				break
			}
		}
		if hasCmp {
			if scrubbed := openAIRedactedEncryptedAttemptWithPlanA(updated, true); scrubbed != nil && len(scrubbed.body) > 0 {
				updated = scrubbed.body
			}
			logOpenAICompactionPlanA("item_id_compaction_degrade", groupID, 0, len(keys))
		}
		return &openAIEncryptedAttemptRetry{
			body:               updated,
			lineageKeys:        keys,
			degradedCompaction: hasCmp,
		}
	}
	code, message := openAIEncryptedRejectionFields(rejection)
	if !isOpenAIInvalidEncryptedContentError(code, message) || !isOpenAIGenericUnlocatedEncryptedMessage(message) || !openAIEncryptedRequestInputUnambiguous(body) {
		return nil
	}
	if optionalRetry := openAIRedactedEncryptedAttemptWithPlanA(body, true); optionalRetry != nil {
		return optionalRetry
	}
	degradedBody, cmpKeys, cmpCount := degradeAllOpenAICompactionsInBody(body)
	if propBody, propKeys, propCount := degradeProprietaryOpenAICompactionsInBody(body); propCount > 0 && len(propBody) > 0 {
		logOpenAICompactionPlanA("redacted_proprietary_compaction_degrade", groupID, 0, propCount)
		var persistKeys []string
		// Only persist an unlocated compaction digest when the entire request
		// carried a single encrypted compaction candidate; mixed histories
		// (e.g. 1 proprietary + 1 native compaction) remain ambiguous.
		if cmpCount == 1 && len(propKeys) == 1 {
			persistKeys = propKeys
		}
		return &openAIEncryptedAttemptRetry{
			body:               propBody,
			lineageKeys:        persistKeys,
			degradedCompaction: true,
		}
	}
	if cmpCount == 0 || len(degradedBody) == 0 {
		return nil
	}
	logOpenAICompactionPlanA("redacted_compaction_degrade", groupID, 0, cmpCount)
	var persistKeys []string
	if len(cmpKeys) == 1 {
		persistKeys = cmpKeys
	}
	return &openAIEncryptedAttemptRetry{
		body:               degradedBody,
		lineageKeys:        persistKeys,
		degradedCompaction: true,
	}
}

func validOpenAIInAppBrowserContextEnvelope(value string) bool {
	trimmed := strings.TrimSpace(value)
	const (
		openPrefix = "<in-app-browser-context"
		closeTag   = "</in-app-browser-context>"
	)
	if !strings.HasPrefix(trimmed, openPrefix) || !strings.HasSuffix(trimmed, closeTag) {
		return false
	}
	rest := trimmed[len(openPrefix):]
	openEnd := strings.IndexByte(rest, '>')
	if openEnd < 0 {
		return false
	}
	attr := rest[:openEnd]
	if attr != "" {
		if attr[0] != ' ' && attr[0] != '\t' && attr[0] != '\n' && attr[0] != '\r' {
			return false
		}
		if strings.TrimSpace(attr) != `source="ambient-ui-state"` {
			return false
		}
	}
	if len(rest)-openEnd-1 < len(closeTag) {
		return false
	}
	inner := rest[openEnd+1 : len(rest)-len(closeTag)]
	if strings.TrimSpace(inner) == "" {
		return false
	}
	return !strings.Contains(inner, openPrefix) && !strings.Contains(inner, closeTag)
}
