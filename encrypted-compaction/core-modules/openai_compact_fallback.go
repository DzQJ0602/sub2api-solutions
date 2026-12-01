package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type openAICompactFallbackSignal struct {
	payload []byte
	message string
}

func (e *openAICompactFallbackSignal) Error() string {
	if e == nil || strings.TrimSpace(e.message) == "" {
		return "upstream compact request failed"
	}
	return e.message
}

func asOpenAICompactFallbackSignal(err error) (*openAICompactFallbackSignal, bool) {
	var signal *openAICompactFallbackSignal
	return signal, errors.As(err, &signal) && signal != nil
}

func isExplicitOpenAICompactContext(c *gin.Context) bool {
	return isOpenAIResponsesCompactPath(c) || isOpenAINativeCompactionV2(c)
}

func newOpenAICompactFallbackSignal(c *gin.Context, payload []byte, message string) error {
	if !isExplicitOpenAICompactContext(c) || IsOpenAICompactRouteNegotiated(c) ||
		!isOpenAICompactModelFailure(http.StatusBadRequest, message, payload) {
		return nil
	}
	return &openAICompactFallbackSignal{
		payload: append([]byte(nil), payload...),
		message: sanitizeUpstreamErrorMessage(strings.TrimSpace(message)),
	}
}

func isExplicitOpenAICompactRequest(c *gin.Context, body []byte) bool {
	return isOpenAIResponsesCompactPath(c) || HasCompactionTriggerInInput(body)
}

// resolveOpenAICompactFallbackModel prefers the account's compact-only rule
// for the client-visible model. The process-wide fallback is used only when
// that account has no matching compact rule.
func (s *OpenAIGatewayService) resolveOpenAICompactFallbackModel(account *Account, requestedModel string) string {
	requestedModel = strings.TrimSpace(requestedModel)
	if account != nil {
		if mapped, matched := account.ResolveCompactMappedModel(requestedModel); matched {
			if mapped = strings.TrimSpace(mapped); mapped != "" {
				if isRetiredOpenAISubscriptionModel(account, mapped) {
					return ""
				}
				return mapped
			}
		}
	}
	if s == nil || s.cfg == nil {
		return ""
	}
	fallback := strings.TrimSpace(s.cfg.Gateway.OpenAICompactModel)
	if fallback == "" || (account != nil && !account.IsModelSupported(fallback)) {
		return ""
	}
	if account != nil {
		if mapping := account.GetModelMapping(); len(mapping) > 0 && !mappingSupportsRequestedModel(mapping, fallback) && !mappingSupportsRequestedModel(mapping, normalizeRequestedModelForLookup(account.Platform, fallback)) {
			return ""
		}
	}
	resolved := strings.TrimSpace(resolveOpenAIAccountUpstreamModelForRequest(account, fallback, false))
	if isRetiredOpenAISubscriptionModel(account, resolved) {
		return ""
	}
	return resolved
}

func isOpenAICompactModelFailure(statusCode int, upstreamMsg string, upstreamBody []byte) bool {
	if isOpenAIContextWindowError(upstreamMsg, upstreamBody) {
		return true
	}
	if statusCode != http.StatusBadRequest && statusCode != http.StatusNotFound {
		return false
	}

	values := []string{
		extractUpstreamErrorCode(upstreamBody),
		upstreamMsg,
		gjson.GetBytes(upstreamBody, "error.type").String(),
		gjson.GetBytes(upstreamBody, "response.error.code").String(),
		gjson.GetBytes(upstreamBody, "response.error.type").String(),
	}
	for _, value := range values {
		value = strings.ToLower(strings.TrimSpace(value))
		switch value {
		case "model_not_found", "model_not_available", "unsupported_model", "invalid_model":
			return true
		}
		if isExplicitOpenAIModelAvailabilityMessage(value) {
			return true
		}
	}
	// Some compact providers return only a failed response shell. It is safe to
	// retry that shape for an explicit compact request, but a populated error is
	// left untouched so business and policy failures keep their original wire.
	if strings.EqualFold(strings.TrimSpace(gjson.GetBytes(upstreamBody, "response.status").String()), "failed") ||
		strings.EqualFold(strings.TrimSpace(gjson.GetBytes(upstreamBody, "status").String()), "failed") {
		for _, path := range []string{
			"error.message", "error.code", "error.type",
			"response.error.message", "response.error.code", "response.error.type",
		} {
			if strings.TrimSpace(gjson.GetBytes(upstreamBody, path).String()) != "" {
				return false
			}
		}
		return strings.TrimSpace(upstreamMsg) == ""
	}
	return false
}

func isExplicitOpenAIModelAvailabilityMessage(value string) bool {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" {
		return false
	}
	for _, phrase := range []string{
		"model not found",
		"model does not exist",
		"model is unavailable",
		"model is not available",
		"model is unsupported",
		"model is not supported",
		"unsupported model",
	} {
		if strings.Contains(value, phrase) {
			return true
		}
	}
	// OpenAI commonly identifies the missing model between the word "model"
	// and the terminal availability phrase, for example: "The model `x` does
	// not exist". Requiring the message to start with the model subject avoids
	// treating unrelated feature errors such as "model output is not supported"
	// as a signal to change models.
	if strings.HasPrefix(value, "the model ") || strings.HasPrefix(value, "model ") {
		return strings.Contains(value, " does not exist") ||
			strings.Contains(value, " was not found") ||
			strings.Contains(value, " is unavailable") ||
			strings.Contains(value, " is not available")
	}
	return false
}

func openAICompactFallbackErrorResponse(resp *http.Response, signal *openAICompactFallbackSignal) (*http.Response, []byte) {
	headers := make(http.Header)
	if resp != nil {
		headers = resp.Header.Clone()
	}
	if headers.Get("Content-Type") == "" {
		headers.Set("Content-Type", "application/json")
	}
	payload := normalizeOpenAICompactFallbackHTTPErrorPayload(signal)
	return &http.Response{
		StatusCode: http.StatusBadRequest,
		Header:     headers,
		Body:       io.NopCloser(bytes.NewReader(payload)),
	}, payload
}

func normalizeOpenAICompactFallbackHTTPErrorPayload(signal *openAICompactFallbackSignal) []byte {
	if signal == nil {
		return nil
	}
	payload := append([]byte(nil), signal.payload...)
	var terminal struct {
		Error    json.RawMessage `json:"error"`
		Response struct {
			Error json.RawMessage `json:"error"`
		} `json:"response"`
	}
	if json.Unmarshal(payload, &terminal) != nil || len(bytes.TrimSpace(terminal.Response.Error)) == 0 ||
		bytes.Equal(bytes.TrimSpace(terminal.Response.Error), []byte("null")) {
		return payload
	}
	// Standard HTTP error handlers consume error.message/type/code. A streamed
	// response.failed terminal nests the same object under response.error, so
	// normalize only that envelope at the stream-to-HTTP boundary.
	normalized, err := json.Marshal(struct {
		Error json.RawMessage `json:"error"`
	}{Error: terminal.Response.Error})
	if err != nil {
		return payload
	}
	return normalized
}

func (s *OpenAIGatewayService) appendOpenAICompactFallbackRetryOps(
	c *gin.Context,
	account *Account,
	resp *http.Response,
	payload []byte,
	message string,
	passthrough bool,
) {
	if account == nil {
		return
	}
	statusCode := http.StatusBadRequest
	requestID := ""
	if resp != nil {
		statusCode = resp.StatusCode
		requestID = resp.Header.Get("x-request-id")
	}
	detail := ""
	if s != nil && s.cfg != nil && s.cfg.Gateway.LogUpstreamErrorBody {
		maxBytes := s.cfg.Gateway.LogUpstreamErrorBodyMaxBytes
		if maxBytes <= 0 {
			maxBytes = 2048
		}
		detail = truncateString(string(payload), maxBytes)
	}
	appendOpsUpstreamError(c, OpsUpstreamErrorEvent{
		ProxyID:              opsUpstreamProxyID(account),
		ProxyName:            opsUpstreamProxyName(account),
		Platform:             account.Platform,
		AccountID:            account.ID,
		AccountName:          account.Name,
		UpstreamStatusCode:   statusCode,
		UpstreamRequestID:    requestID,
		Passthrough:          passthrough,
		Kind:                 "retry",
		Reason:               "compact_model_fallback",
		Message:              sanitizeUpstreamErrorMessage(strings.TrimSpace(message)),
		Detail:               detail,
		UpstreamResponseBody: detail,
	})
}

// prepareOpenAICompactFallbackRetry returns a body for one safe, same-account
// retry. Callers invoke it only before any downstream response has been
// written; it changes the model and deliberately leaves path, trigger, and
// native-v2 context state untouched.
func (s *OpenAIGatewayService) prepareOpenAICompactFallbackRetry(
	c *gin.Context,
	account *Account,
	requestedModel string,
	currentBody []byte,
	statusCode int,
	upstreamMsg string,
	upstreamBody []byte,
	alreadyRetried bool,
) ([]byte, string, bool) {
	if alreadyRetried || IsOpenAICompactRouteNegotiated(c) || !isExplicitOpenAICompactRequest(c, currentBody) ||
		!isOpenAICompactModelFailure(statusCode, upstreamMsg, upstreamBody) {
		return currentBody, "", false
	}
	fallbackModel := s.resolveOpenAICompactFallbackModel(account, requestedModel)
	currentModel := strings.TrimSpace(gjson.GetBytes(currentBody, "model").String())
	if fallbackModel == "" || strings.EqualFold(fallbackModel, currentModel) {
		return currentBody, "", false
	}
	retryBody := ReplaceModelInBody(currentBody, fallbackModel)
	if strings.EqualFold(strings.TrimSpace(gjson.GetBytes(retryBody, "model").String()), currentModel) {
		return currentBody, "", false
	}
	return retryBody, fallbackModel, true
}

func (s *OpenAIGatewayService) applyOpenAIPassthroughCompactFallbackFromSignal(
	c *gin.Context,
	account *Account,
	requestedModel string,
	body []byte,
	err error,
	alreadyRetried bool,
	resp *http.Response,
) ([]byte, string, bool) {
	signal, ok := asOpenAICompactFallbackSignal(err)
	if !ok {
		return body, "", false
	}
	retryBody, fallbackModel, retry := s.prepareOpenAICompactFallbackRetry(
		c, account, requestedModel, body, http.StatusBadRequest, signal.message, signal.payload, alreadyRetried,
	)
	if !retry {
		return body, "", false
	}
	s.appendOpenAICompactFallbackRetryOps(c, account, resp, signal.payload, signal.message, true)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	fromModel := strings.TrimSpace(gjson.GetBytes(body, "model").String())
	accountName := ""
	if account != nil {
		accountName = account.Name
	}
	SetOpsUpstreamModel(c, fallbackModel)
	logger.LegacyPrintf(
		"service.openai_gateway",
		"[OpenAI passthrough] Retrying explicit compact request once with fallback model (account: %s, from: %s, to: %s, upstream_code: %s)",
		accountName, fromModel, fallbackModel, extractUpstreamErrorCode(signal.payload),
	)
	return retryBody, fallbackModel, true
}

const compactRouteNegotiatedKey = "openai_compact_route_negotiated"
const compactNegotiationClientStreamKey = "openai_compact_negotiation_client_stream"

// MarkOpenAICompactNegotiationClientStream preserves the wire preference only
// for a negotiated fallback. Successful legacy compact calls keep their unary contract.
func MarkOpenAICompactNegotiationClientStream(c *gin.Context) {
	c.Set(compactNegotiationClientStreamKey, true)
}

func prepareOpenAICompactRouteFallback(ctx context.Context, c *gin.Context, body []byte, status int, rejection []byte) ([]byte, bool) {
	if c == nil || !isOpenAIResponsesCompactPath(c) || c.GetBool(compactRouteNegotiatedKey) || ctx.Err() != nil || (c.Request != nil && c.Request.Context().Err() != nil) || OpenAIHeaderWaitDisconnected(c) {
		return nil, false
	}
	if isOpenAICompactAmbiguousUpstreamFailure(c, "/v1/responses/compact", status, rejection) {
		return nil, false
	}
	codes, _ := collectOpenAICompactErrorCodesAndTypes(rejection)
	allExplicitRouteMissing := len(codes) > 0
	hasNonRouteCode := false
	for _, m := range codes {
		if !isExplicitOpenAICompactRouteMissingCode(m) {
			allExplicitRouteMissing = false
			hasNonRouteCode = true
		}
	}
	switch status {
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
		if hasNonRouteCode {
			return nil, false
		}
	case http.StatusBadGateway:
		// An empty 502 or a pending settlement cannot establish nonexecution.
		if !allExplicitRouteMissing {
			return nil, false
		}
	default:
		return nil, false
	}
	if openAIEncryptedRejectionHasOutputUsage(rejection) || !openAIEncryptedJSONUnambiguous(body) {
		return nil, false
	}
	input := gjson.GetBytes(body, "input")
	var items []json.RawMessage
	switch {
	case input.IsArray():
		if json.Unmarshal([]byte(input.Raw), &items) != nil {
			return nil, false
		}
	case input.Type == gjson.String:
		msg, _ := json.Marshal(map[string]string{"role": "user", "content": input.Str})
		items = append(items, msg)
	case input.IsObject():
		items = append(items, json.RawMessage(input.Raw))
	default:
		return nil, false
	}
	next := items[:0]
	for _, item := range items {
		if gjson.GetBytes(item, "type").String() != "compaction_trigger" {
			next = append(next, item)
		}
	}
	next = append(next, json.RawMessage(`{"type":"compaction_trigger"}`))
	result, err := sjson.SetBytes(body, "input", next)
	if err != nil {
		return nil, false
	}
	result, err = sjson.SetBytes(result, "stream", true)
	if err != nil {
		return nil, false
	}
	// Stop the compact heartbeat before the final downstream commit check.
	if StopOpenAICompactSSEKeepaliveCommitted(c) || (c.Writer != nil && c.Writer.Written()) {
		return nil, false
	}
	if c.GetBool(compactNegotiationClientStreamKey) {
		MarkOpenAICompactClientStream(c)
	}
	c.Set(compactRouteNegotiatedKey, true)
	return result, true
}

func hasNonEmptyNegotiatedCompactionCheckpoint(response []byte) bool {
	out := gjson.GetBytes(response, "output")
	if !out.IsArray() {
		return false
	}
	for _, item := range out.Array() {
		if !item.IsObject() || !isResponsesCompactionItemType(item.Get("type").String()) {
			continue
		}
		ec := item.Get("encrypted_content")
		if ec.Type == gjson.String && isStructurallyValidCompactionEncryptedContent(ec.Str) {
			return true
		}
	}
	return false
}

func hasOpenAICompactSettlementOrPendingMarker(raw string) bool {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return false
	}
	if strings.Contains(s, "settlement") {
		return true
	}
	for _, tok := range strings.FieldsFunc(s, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9')
	}) {
		if tok == "pending" {
			return true
		}
	}
	return false
}

func isExplicitOpenAICompactRouteMissingCode(code string) bool {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "route_not_found", "endpoint_not_found", "unsupported_endpoint", "method_not_allowed", "not_implemented":
		return true
	default:
		return false
	}
}

func collectOpenAICompactErrorCodesAndTypes(rejection []byte) (codes []string, types []string) {
	seenCode := map[string]struct{}{}
	seenType := map[string]struct{}{}
	addCode := func(v string) {
		s := strings.ToLower(strings.TrimSpace(v))
		if s == "" {
			return
		}
		if _, ok := seenCode[s]; !ok {
			seenCode[s] = struct{}{}
			codes = append(codes, s)
		}
	}
	addType := func(v string) {
		s := strings.ToLower(strings.TrimSpace(v))
		if s == "" {
			return
		}
		if _, ok := seenType[s]; !ok {
			seenType[s] = struct{}{}
			types = append(types, s)
		}
	}
	addCode(extractUpstreamErrorCode(rejection))
	for _, p := range []string{"error.code", "code", "response.code", "response.error.code", "data.error.code", "data.code"} {
		if v := gjson.GetBytes(rejection, p); v.Type == gjson.String {
			addCode(v.Str)
		}
	}
	for _, p := range []string{"error.type", "type", "response.type", "response.error.type", "data.error.type", "data.type"} {
		if v := gjson.GetBytes(rejection, p); v.Type == gjson.String {
			addType(v.Str)
		}
	}
	for _, msgPath := range []string{"error.message", "message", "response.error.message"} {
		inner := strings.TrimSpace(gjson.GetBytes(rejection, msgPath).String())
		if inner == "" {
			continue
		}
		firstBrace := strings.IndexByte(inner, '{')
		lastBrace := strings.LastIndexByte(inner, '}')
		if firstBrace < 0 || lastBrace < firstBrace {
			continue
		}
		frag := inner[firstBrace : lastBrace+1]
		for _, p := range []string{"error.code", "code", "response.code", "response.error.code", "data.error.code", "data.code"} {
			if v := gjson.Get(frag, p); v.Type == gjson.String {
				addCode(v.Str)
			}
		}
		for _, p := range []string{"error.type", "type", "response.type", "response.error.type", "data.error.type", "data.type"} {
			if v := gjson.Get(frag, p); v.Type == gjson.String {
				addType(v.Str)
			}
		}
	}
	return codes, types
}

func IsOpenAICompactRouteNegotiated(c *gin.Context) bool {
	return c != nil && c.GetBool(compactRouteNegotiatedKey)
}

func isOpenAICompactAmbiguousUpstreamFailure(c *gin.Context, upstreamPath string, status int, rejection []byte) bool {
	trimmedPath := strings.TrimRight(strings.TrimSpace(upstreamPath), "/")
	pathIsCompact := trimmedPath != "" && (strings.HasSuffix(trimmedPath, "/responses/compact") || strings.Contains(trimmedPath, "/responses/compact/"))
	negotiatedCompact := IsOpenAICompactRouteNegotiated(c)
	onCompact := pathIsCompact || negotiatedCompact || isExplicitOpenAICompactContext(c)
	if !onCompact {
		return false
	}
	codes, types := collectOpenAICompactErrorCodesAndTypes(rejection)
	for _, m := range codes {
		if hasOpenAICompactSettlementOrPendingMarker(m) {
			return true
		}
	}
	for _, t := range types {
		if hasOpenAICompactSettlementOrPendingMarker(t) {
			return true
		}
	}
	if status == http.StatusBadGateway || status == http.StatusGatewayTimeout || status == 524 {
		if negotiatedCompact || len(codes) == 0 {
			return true
		}
		for _, m := range codes {
			if !isExplicitOpenAICompactRouteMissingCode(m) {
				return true
			}
		}
		return false
	}
	return false
}

func handleExplicitOpenAICompactUnexpectedRedirect(c *gin.Context, account *Account, resp *http.Response, passthrough bool) error {
	statusCode := 0
	if resp != nil {
		statusCode = resp.StatusCode
		if resp.Body != nil {
			_, _ = io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
		}
	}
	msg := fmt.Sprintf("Upstream returned unexpected status %d for compact request", statusCode)
	platform := ""
	var accountID int64
	accountName := ""
	if account != nil {
		platform = account.Platform
		accountID = account.ID
		accountName = account.Name
	}
	if c != nil {
		appendOpsUpstreamError(c, OpsUpstreamErrorEvent{
			ProxyID:            opsUpstreamProxyID(account),
			ProxyName:          opsUpstreamProxyName(account),
			Platform:           platform,
			AccountID:          accountID,
			AccountName:        accountName,
			UpstreamStatusCode: statusCode,
			Passthrough:        passthrough,
			Kind:               "http_error",
			Message:            msg,
		})
		setOpsUpstreamError(c, statusCode, msg, "")
		committed := StopOpenAICompactSSEKeepaliveCommitted(c)
		if !IsResponseCommitted(c) {
			if (committed && openAICompactClientWantsStream(c)) || (c.Writer != nil && c.Writer.Written() && strings.Contains(c.Writer.Header().Get("Content-Type"), "text/event-stream")) {
				writeOpenAICompactSSEFailureMessage(c, http.StatusBadGateway, "upstream_error", msg)
			} else {
				c.JSON(http.StatusBadGateway, gin.H{"error": gin.H{"type": "upstream_error", "message": msg}})
			}
			MarkResponseCommitted(c)
		}
	}
	return fmt.Errorf("compact upstream unexpected status %d", statusCode)
}

func isExplicitOpenAICompactStatusAllowed(raw gjson.Result) bool {
	if !raw.Exists() {
		return true
	}
	return raw.Type == gjson.String && strings.EqualFold(strings.TrimSpace(raw.Str), "completed")
}

func hasContradictoryCompactionItemStatus(body []byte) bool {
	output := gjson.GetBytes(body, "output")
	if !output.IsArray() {
		return false
	}
	for _, item := range output.Array() {
		t := strings.ToLower(strings.TrimSpace(item.Get("type").String()))
		if t == "compaction" || t == "compaction_summary" {
			if !isExplicitOpenAICompactStatusAllowed(item.Get("status")) {
				return true
			}
		}
	}
	return false
}

// hasOpenAICompactErrorEnvelope reports whether a 2xx compact payload is an
// error envelope. Successful Responses objects carry "error": null, so a null,
// false, blank or empty error member is not an error; anything else is.
func hasOpenAICompactErrorEnvelope(body []byte) bool {
	if len(body) == 0 || !gjson.ValidBytes(body) {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "type").String())) {
	case "error", "response.failed":
		return true
	}
	for _, path := range []string{"error", "response.error", "data.error", "data.response.error"} {
		value := gjson.GetBytes(body, path)
		if value.Type == gjson.Number && value.Num == 0 {
			// A bare zero is a "no error" code, not an envelope.
			continue
		}
		if openAICompactErrorValuePresent(value) {
			return true
		}
	}
	return false
}

func openAICompactErrorValuePresent(value gjson.Result) bool {
	if !value.Exists() {
		return false
	}
	switch value.Type {
	case gjson.Null, gjson.False:
		return false
	case gjson.String:
		return strings.TrimSpace(value.Str) != ""
	case gjson.JSON:
		present := false
		value.ForEach(func(_, member gjson.Result) bool {
			present = openAICompactErrorValuePresent(member)
			return !present
		})
		return present
	default:
		// Numbers, zero included, and true.
		return true
	}
}

// openAICompactNonErrorUsageHasTokens reports billed tokens reported outside
// any error member. Usage inside an error envelope stays available for
// accounting but is never evidence of a completed compact turn.
func openAICompactNonErrorUsageHasTokens(body []byte) bool {
	for _, path := range []string{"usage", "response.usage", "data.usage", "data.response.usage"} {
		if usage, ok := openAIUsageFromGJSON(gjson.GetBytes(body, path)); ok && openAIUsageHasTokens(&usage) {
			return true
		}
	}
	return false
}

// openAICompactSSETerminalClass groups the SSE event types that end a turn.
func openAICompactSSETerminalClass(eventType string) int {
	switch strings.TrimSpace(eventType) {
	case "response.completed", "response.done":
		return 1
	case "response.incomplete":
		return 2
	case "response.failed", "error":
		return 3
	case "response.cancelled", "response.canceled":
		return 4
	}
	return 0
}

// openAICompactSSEEventNameConflict reports an SSE event whose event-line name
// and payload type disagree about a completed terminal. Clients may dispatch
// on either field, so such a frame cannot be validated as one event.
func openAICompactSSEEventNameConflict(eventName string, data []byte) bool {
	payloadType := strings.TrimSpace(gjson.GetBytes(data, "type").String())
	if payloadType == "" {
		return false
	}
	nameClass := openAICompactSSETerminalClass(eventName)
	payloadClass := openAICompactSSETerminalClass(payloadType)
	if nameClass == 1 || nameClass == 2 {
		return payloadClass != nameClass
	}
	return payloadClass == 1 && nameClass != 0
}

// A split payload is revalidated as each line arrives, so both its size and
// its line count are bounded.
const (
	openAICompactSSEJoinLimit    = 1 << 20
	openAICompactSSEJoinMaxLines = 256
)

// openAICompactSSEDataJoiner reassembles a JSON payload that an upstream split
// across several data lines of one SSE event. The line breaks sit between JSON
// tokens, so the payload is validated and forwarded as a single data line.
type openAICompactSSEDataJoiner struct {
	pending   string
	lines     int
	waiting   bool
	malformed bool
	seen      bool
}

// push returns the payload to process now. wait reports that the line must be
// held until the rest of the payload, or the end of the event, arrives.
func (j *openAICompactSSEDataJoiner) push(data string) (payload string, wait bool) {
	if strings.TrimSpace(data) != "" {
		j.seen = true
	}
	if j.malformed {
		return "", true
	}
	if j.waiting {
		joined := j.pending + "\n" + data
		j.lines++
		if len(joined) > openAICompactSSEJoinLimit || j.lines > openAICompactSSEJoinMaxLines {
			j.pending, j.waiting, j.malformed = "", false, true
			return "", true
		}
		if !gjson.Valid(joined) {
			j.pending = joined
			return "", true
		}
		j.pending, j.waiting = "", false
		return strings.ReplaceAll(joined, "\n", " "), false
	}
	trimmed := strings.TrimSpace(data)
	if trimmed != "" && trimmed != "[DONE]" && (trimmed[0] == '{' || trimmed[0] == '[') && !gjson.Valid(trimmed) {
		if len(data) > openAICompactSSEJoinLimit {
			j.malformed = true
			return "", true
		}
		j.pending, j.lines, j.waiting = data, 1, true
		return "", true
	}
	return data, false
}

// dataSeen reports whether the current event already carried a payload. SSE
// lets an event name follow its data, but then the name would relabel a
// payload that was validated without it.
func (j *openAICompactSSEDataJoiner) dataSeen() bool {
	return j.seen
}

// endEvent resets the joiner at the blank line that ends an event and reports
// whether the event ended with an unfinished payload.
func (j *openAICompactSSEDataJoiner) endEvent() bool {
	unfinished := j.waiting || j.malformed
	*j = openAICompactSSEDataJoiner{}
	return unfinished
}

type openAICompactStreamItem struct {
	id         string
	index      int64
	hasIndex   bool
	done       bool
	checkpoint bool
	content    bool
}

// openAICompactStreamEvidence decides whether a compact turn delivered as SSE
// may end with a completed terminal.
//
// Compaction items are reconciled per item: response.output_item.done is the
// authoritative final form and replaces an earlier response.output_item.added
// for the same item. Only a structurally valid encrypted_content is a
// checkpoint; summary text alone is not.
//
// Three things reject the turn for good: a compaction item whose done form is
// not completed, an error envelope outside a typed failure event, and an item
// event with duplicate members. Usage and output reported by failure events
// stay available to the caller for accounting but are never success evidence.
type openAICompactStreamEvidence struct {
	items          []openAICompactStreamItem
	nonErrorOutput bool
	nonErrorUsage  bool
	rejected       bool
}

func (e *openAICompactStreamEvidence) observe(eventType string, data []byte, hasEventOutput bool) {
	if e == nil || len(data) == 0 || !gjson.ValidBytes(data) {
		return
	}
	eventType = strings.TrimSpace(eventType)
	if eventType == "error" || eventType == "response.failed" {
		return
	}
	if hasOpenAICompactErrorEnvelope(data) {
		e.rejected = true
		return
	}
	if hasEventOutput {
		e.nonErrorOutput = true
	}
	if !e.nonErrorUsage && openAICompactNonErrorUsageHasTokens(data) {
		e.nonErrorUsage = true
	}
	if eventType == "response.output_item.added" || eventType == "response.output_item.done" {
		item := gjson.GetBytes(data, "item")
		if !item.IsObject() || !isOpenAICompactStreamItemKind(item.Get("type").String()) {
			return
		}
		if !openAIEncryptedJSONUnambiguous(data) {
			e.rejected = true
			return
		}
		e.observeItem(item, gjson.GetBytes(data, "output_index"), eventType == "response.output_item.done")
	}
}

func isOpenAICompactStreamItemKind(itemType string) bool {
	switch strings.ToLower(strings.TrimSpace(itemType)) {
	case "compaction", "compaction_summary":
		return true
	}
	return false
}

func (e *openAICompactStreamEvidence) observeItem(item, outputIndex gjson.Result, done bool) {
	statusOK := isExplicitOpenAICompactStatusAllowed(item.Get("status"))
	if done && !statusOK {
		// Sticky: no later event for this or any other item may undo it.
		e.rejected = true
	}
	id := strings.TrimSpace(item.Get("id").String())
	hasIndex := outputIndex.Type == gjson.Number
	index := outputIndex.Int()
	slot := e.matchItem(id, index, hasIndex, done)
	if slot == nil {
		e.items = append(e.items, openAICompactStreamItem{})
		slot = &e.items[len(e.items)-1]
	} else if slot.done && !done {
		// A late added event never overrides the authoritative done form.
		return
	}
	if id != "" {
		slot.id = id
	}
	if hasIndex {
		slot.index, slot.hasIndex = index, true
	}
	ec := item.Get("encrypted_content")
	slot.done = done
	slot.checkpoint = statusOK && isResponsesCompactionItemType(item.Get("type").String()) &&
		ec.Type == gjson.String && isStructurallyValidCompactionEncryptedContent(ec.Str)
	slot.content = statusOK && (strings.TrimSpace(ec.String()) != "" ||
		strings.TrimSpace(item.Get("summary").String()) != "" ||
		(item.Get("content").IsArray() && len(item.Get("content").Array()) > 0))
}

// matchItem finds the tracked item an event refers to: by id, then by
// output_index when the ids do not contradict each other, and for a done event
// without a usable key, the oldest item still waiting for its done form. Two
// different ids are always two items, so one can never overwrite the other.
func (e *openAICompactStreamEvidence) matchItem(id string, index int64, hasIndex, done bool) *openAICompactStreamItem {
	if id != "" {
		for i := range e.items {
			if e.items[i].id == id {
				return &e.items[i]
			}
		}
	}
	if hasIndex {
		for i := range e.items {
			slot := &e.items[i]
			if slot.hasIndex && slot.index == index && (id == "" || slot.id == "") {
				return slot
			}
		}
	}
	if done {
		for i := range e.items {
			slot := &e.items[i]
			if !slot.done && (id == "" || slot.id == "") && (!hasIndex || !slot.hasIndex) {
				return slot
			}
		}
	}
	return nil
}

// completedTerminalOK reports whether a response.completed / response.done
// event may close this compact turn successfully. A negotiated turn requires
// a structurally valid checkpoint.
func (e *openAICompactStreamEvidence) completedTerminalOK(data []byte, semanticOutputSeen, negotiated bool) bool {
	if e == nil || e.rejected || len(data) == 0 || !gjson.ValidBytes(data) ||
		!openAIEncryptedJSONUnambiguous(data) || hasOpenAICompactErrorEnvelope(data) {
		return false
	}
	response := gjson.GetBytes(data, "response")
	if !response.IsObject() {
		return false
	}
	respRaw := []byte(response.Raw)
	if !isExplicitOpenAICompactStatusAllowed(response.Get("status")) || hasContradictoryCompactionItemStatus(respRaw) {
		return false
	}
	hasCheckpoint := hasNonEmptyNegotiatedCompactionCheckpoint(respRaw)
	hasContent := false
	for i := range e.items {
		hasCheckpoint = hasCheckpoint || e.items[i].checkpoint
		hasContent = hasContent || e.items[i].content
	}
	if negotiated {
		return hasCheckpoint
	}
	if hasCheckpoint || hasContent || semanticOutputSeen || e.nonErrorOutput || e.nonErrorUsage {
		return true
	}
	output := response.Get("output")
	return output.IsArray() && len(output.Array()) > 0
}

// openAICompactBufferedSSERejected applies the streaming compact rules to an
// SSE body that is converted to JSON after it was read in full. The JSON
// validator only sees the first completed response object, so everything
// around it is judged here: a failure or incomplete terminal anywhere in the
// body, an error envelope outside a typed failure event, a compaction item
// whose done form is not completed, and an event whose name and payload type
// disagree about completion.
func openAICompactBufferedSSERejected(bodyText string, completedSupersedesBareError bool) bool {
	evidence := &openAICompactStreamEvidence{}
	failed, bareError, conflict := false, false, false
	visit := func(eventName, value string) {
		value = strings.TrimSpace(value)
		if value == "" || value == "[DONE]" {
			return
		}
		data := []byte(value)
		if openAICompactSSEEventNameConflict(eventName, data) {
			conflict = true
		}
		eventType := effectiveOpenAISSEEventType(data, eventName)
		switch openAICompactSSETerminalClass(eventType) {
		case 1:
			bareError = false
		case 2, 4:
			failed = true
		case 3:
			if eventType == "error" && completedSupersedesBareError {
				bareError = true
			} else {
				failed = true
			}
		}
		evidence.observe(eventType, data, false)
	}
	var parser openAICompatSSEFrameParser
	emit := func(frame openAICompatSSEFrame, ok bool) {
		if !ok {
			return
		}
		if gjson.Valid(frame.Data) {
			visit(frame.EventType, frame.Data)
			return
		}
		for _, value := range strings.Split(frame.Data, "\n") {
			visit(frame.EventType, value)
		}
	}
	for _, line := range strings.Split(bodyText, "\n") {
		emit(parser.AddLine(strings.TrimRight(line, "\r")))
	}
	emit(parser.Finish())
	return failed || bareError || conflict || evidence.rejected
}

func validateExplicitOpenAICompactJSONBody(body []byte, requireCheckpoint bool) error {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || !gjson.ValidBytes(trimmed) {
		return errors.New("upstream compact response ended without a completed checkpoint")
	}
	parsed := gjson.ParseBytes(trimmed)
	if !parsed.IsObject() || len(parsed.Map()) == 0 {
		return errors.New("upstream compact response ended without a completed checkpoint")
	}
	if !isExplicitOpenAICompactStatusAllowed(gjson.GetBytes(trimmed, "status")) || hasContradictoryCompactionItemStatus(trimmed) {
		return errors.New("upstream compact response ended without a completed checkpoint")
	}
	// An HTTP 200 error envelope is never a compact success, and duplicate
	// members would make the verdict depend on which parser reads the body.
	if hasOpenAICompactErrorEnvelope(trimmed) || !openAIEncryptedJSONUnambiguous(trimmed) {
		return errors.New("upstream compact response ended without a completed checkpoint")
	}
	if requireCheckpoint {
		if !hasNonEmptyNegotiatedCompactionCheckpoint(trimmed) {
			return errors.New("upstream compact stream ended without a completed checkpoint")
		}
		return nil
	}
	// Usage reported inside an error member is accounting data, not evidence.
	if !openAICompactNonErrorUsageHasTokens(trimmed) &&
		!hasNonEmptyNegotiatedCompactionCheckpoint(trimmed) &&
		strings.TrimSpace(gjson.GetBytes(trimmed, "id").String()) == "" &&
		!gjson.GetBytes(trimmed, "output").IsArray() {
		return errors.New("upstream compact response ended without a completed checkpoint")
	}
	return nil
}

func finishNegotiatedOpenAICompact(c *gin.Context, terminal string, final []byte) ([]byte, error) {
	if c == nil || !c.GetBool(compactRouteNegotiatedKey) {
		return final, nil
	}
	if (terminal != "response.completed" && terminal != "response.done") ||
		validateExplicitOpenAICompactJSONBody(final, true) != nil {
		return nil, errors.New("upstream compact stream ended without a completed checkpoint")
	}
	return sjson.SetBytes(final, "object", "response.compaction")
}
