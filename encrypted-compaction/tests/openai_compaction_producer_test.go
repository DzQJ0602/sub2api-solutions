package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestV17ProducerBoundaries(t *testing.T) {
	defer setOpenAICompactionPlanAGroupsForTest("32,37")()
	ctx := context.Background()
	svc := &OpenAIGatewayService{}
	sender := &Account{ID: 52, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{"base_url": "https://relay-siwc.example.com"}}
	target := &Account{ID: 21, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	checkpoint := "gAAAAA" + strings.Repeat("x", 100) // Even an unexpected format belongs to the observed issuer.
	item := map[string]any{"type": "compaction", "encrypted_content": checkpoint}
	event, _ := json.Marshal(map[string]any{"type": "response.output_item.done", "item": item})
	svc.observeOpenAICompaction(ctx, 32, sender, event, "response.output_item.done")
	keys := map[string]struct{}{openAICompactionLineageKey(checkpoint): {}}
	require.Empty(t, svc.protectOwnedCompactionLineage(ctx, 32, sender.ID, keys))
	require.Len(t, svc.protectOwnedCompactionLineage(ctx, 32, target.ID, keys), 1)
	region := map[string]any{"previous_response_id": "resp_v17", "prompt_cache_key": "cache", "input": []any{
		item, map[string]any{"type": "message", "role": "user", "content": "continue", "encrypted_content": "msg-secret"},
		map[string]any{"type": "function_call", "call_id": "c1", "name": "inspect", "arguments": "{}", "encrypted_function_args": []any{"args-secret"}},
		map[string]any{"type": "function_call_output", "call_id": "c1", "encrypted_content": "outer-secret", "output": map[string]any{"encrypted_content": "nested-secret", "text": "plain"}},
	}}
	raw, _ := json.MarshalIndent(region, "", "  ")
	require.NoError(t, svc.getOpenAIWSStateStore().BindResponseAccount(ctx, 32, "resp_v17", sender.ID, time.Hour))
	kept, n, err := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, sender, raw, openAICompactionWire{})
	require.NoError(t, err)
	require.Zero(t, n)
	require.True(t, bytes.Equal(raw, kept))
	cross, n, err := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, target, raw, openAICompactionWire{})
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.False(t, bytes.Contains(cross, []byte(checkpoint)))
	for _, needle := range []string{"msg-secret", "args-secret", "outer-secret", "nested-secret", "previous_response_id"} {
		require.False(t, bytes.Contains(cross, []byte(needle)))
	}
	for path, want := range map[string]string{"input.1.content": "continue", "input.2.call_id": "c1", "input.2.arguments": "{}", "input.2.name": "inspect", "input.3.output.text": "plain", "input.3.call_id": "c1", "prompt_cache_key": "cache"} {
		require.Equal(t, want, gjson.GetBytes(cross, path).String())
	}
	// A format-compatible target in another group has no evidence for changing these bytes.
	unknown, n, err := svc.prepareOpenAICompactionPlanAPreflight(ctx, 37, target, raw, openAICompactionWire{})
	require.NoError(t, err)
	require.Zero(t, n)
	require.True(t, bytes.Equal(raw, unknown))
	// Plain user text mentioning "compaction" with duplicate unrelated key is not a compaction item
	plainDup := []byte(`{"extra":1,"extra":2,"input":[{"type":"reasoning","encrypted_content":"gAAAAArsn"},{"type":"message","role":"user","content":"explain compaction algorithm"}]}`)
	pOut, pN, pErr := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, target, plainDup, openAICompactionWire{ambiguous: true})
	require.NoError(t, pErr)
	require.Zero(t, pN)
	require.Equal(t, plainDup, pOut)
	for _, bad := range []string{
		`{"input":[{"type":"compaction","encrypted_content":"siwc-compact-sample"}]}`,
		`{"input":[{"type":"compaction","encrypted_content":"siwc-compact-sample"},{"role":"user","content":"a","content":"b"}]}`,
	} {
		_, _, err := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, target, []byte(bad), openAICompactionWire{})
		require.ErrorIs(t, err, errCompactionHistory)
	}
}

func TestV17NegotiatedRoute(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
		ok     bool
	}{
		{405, "method_not_allowed", true}, {501, "not_implemented", true}, {404, "endpoint_not_found", true},
		{502, "route_not_found", true}, {502, "", false}, {502, "w6_settlement_pending", false}, {404, "model_not_found", false},
	} {
		c := newOpenAICompactFallbackTestContext(t, "/v1/responses/compact")
		body := []byte(`{"model":"allowed","input":[{"role":"user","content":"hello"}]}`)
		errBody, _ := json.Marshal(map[string]any{"error": map[string]string{"code": tc.code}})
		fallback, ok := prepareOpenAICompactRouteFallback(context.Background(), c, body, tc.status, errBody)
		require.Equal(t, tc.ok, ok)
		if ok {
			require.True(t, gjson.GetBytes(fallback, "stream").Bool())
			require.True(t, HasCompactionTriggerInInput(fallback))
			_, again := prepareOpenAICompactRouteFallback(context.Background(), c, body, tc.status, errBody)
			require.False(t, again)
		}
	}
}

func TestV17_4GatekeeperRegressions(t *testing.T) {
	gin.SetMode(gin.TestMode)
	defer setOpenAICompactionPlanAGroupsForTest("32")()
	ctx := context.Background()
	svc := &OpenAIGatewayService{}
	oauthTarget := &Account{ID: 259, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	c2cTarget := &Account{ID: 9002, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{"base_url": "https://relay-c2c-a.example.com"}}
	emptyHostTarget := &Account{ID: 260, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{}}
	exampleHostTarget := &Account{ID: 261, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{"base_url": "https://relay.example"}}

	// 1. Huge exponent 1e400 + metadata value="type"/key="compaction" + Chinese \uXXXX + duplicate key MUST NOT false-positive!
	trickyPlain := []byte(`{"huge_num":1e400,"metadata":{"hint":"type","compaction":"none","nested":{"type":"compaction"}},"dup":1,"dup":2,"input":[{"type":"reasoning","encrypted_content":"gAAAAArsn"},{"type":"message","role":"user","content":"\u4e2d\u6587 normal prompt"},{"type":"function_call_output","call_id":"c1","output":{"type":"compaction"}}]}`)
	require.False(t, rawBodyLikelyHasCompactionItem(trickyPlain))
	out, n, err := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, oauthTarget, trickyPlain, openAICompactionWire{ambiguous: true})
	require.NoError(t, err)
	require.Zero(t, n)
	require.Equal(t, trickyPlain, out)

	// 2. Unicode-escaped \u0069nput / \u0074ype / \u0063ompaction OR duplicate "input" key MUST still return errCompactionHistory!
	for _, smuggle := range []string{
		`{"dup":1,"dup":2,"\u0069nput":[{"\u0074ype":"\u0063ompaction","encrypted_content":"siwc-compact-x"},{"role":"user","content":"hi"}]}`,
		`{"input":[{"type":"compaction","encrypted_content":"siwc-compact-x"}],"input":[{"role":"user","content":"hi"}]}`,
		`{"response":{"input":[{"type":"compaction_summary","encrypted_content":"siwc-compact-x"}],"dup":1,"dup":2}}`,
	} {
		require.True(t, rawBodyLikelyHasCompactionItem([]byte(smuggle)), smuggle)
		_, _, err = svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, oauthTarget, []byte(smuggle), openAICompactionWire{ambiguous: true})
		require.ErrorIs(t, err, errCompactionHistory)
	}

	// 3. Cold-cache c2c: to empty host or *.example MUST degrade; cold-cache gAAAAA* to c2cHost MUST degrade & strip unbound previous_response_id
	require.True(t, incompatibleOpenAICompaction(emptyHostTarget, compactionProducerHost(emptyHostTarget), "c2c:v1:abc"))
	require.True(t, incompatibleOpenAICompaction(exampleHostTarget, compactionProducerHost(exampleHostTarget), "c2c:v1:abc"))
	coldToC2C := []byte(`{"previous_response_id":"resp_unbound_foreign","input":[{"type":"compaction","encrypted_content":"gAAAAABforeignNativexxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},{"role":"user","content":"continue"}]}`)
	degC2C, nC2C, err := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, c2cTarget, coldToC2C, openAICompactionWire{})
	require.NoError(t, err)
	require.Equal(t, 1, nC2C)
	require.NotContains(t, string(degC2C), "gAAAAABforeignNativexxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
	require.NotContains(t, string(degC2C), "resp_unbound_foreign")

	// 4a. Incomplete HTTP 413 via BOTH handleErrorResponse AND readOpenAIUpstreamError -> failoverOpenAIUpstreamHTTPError MUST NOT trigger failover
	oversize413 := `{"error":{"type":"invalid_request_error","code":"request_too_large","message":"Request body too large"}}` + strings.Repeat(" ", int(openAIUpstreamErrorBodyReadLimitForConfig(nil))+16)
	w413 := httptest.NewRecorder()
	c413, _ := gin.CreateTestContext(w413)
	c413.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	resp413 := &http.Response{StatusCode: http.StatusRequestEntityTooLarge, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(oversize413))}
	_, err413 := svc.handleErrorResponse(ctx, resp413, c413, emptyHostTarget, []byte(`{"model":"gpt-6-sol"}`), "gpt-6-sol")
	require.Error(t, err413)
	var failoverErr *UpstreamFailoverError
	require.False(t, errors.As(err413, &failoverErr), "incomplete 413 must never trigger account failover")

	wCC413 := httptest.NewRecorder()
	cCC413, _ := gin.CreateTestContext(wCC413)
	cCC413.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	respCC413 := &http.Response{StatusCode: http.StatusRequestEntityTooLarge, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(oversize413))}
	rbCC, msgCC := svc.readOpenAIUpstreamError(respCC413)
	require.Nil(t, svc.failoverOpenAIUpstreamHTTPError(ctx, cCC413, emptyHostTarget, respCC413, rbCC, msgCC, "gpt-6-sol"))
	_, errCC413 := svc.handleErrorResponse(ctx, respCC413, cCC413, emptyHostTarget, []byte(`{"model":"gpt-6-sol"}`), "gpt-6-sol")
	require.False(t, errors.As(errCC413, &failoverErr))

	// 4b. error.usage.output_tokens > 0 MUST be detected as output usage (blocking HTTP 400/429 retry/failover)
	require.True(t, openAIEncryptedRejectionHasOutputUsage([]byte(`{"error":{"code":"invalid_encrypted_content","usage":{"input_tokens":10,"output_tokens":4}}}`)))
	require.True(t, openAIEncryptedRejectionHasOutputUsage([]byte(`{"data":{"error":{"code":"rate_limit_exceeded","usage":{"output_tokens":2}}}}`)))

	// 5. Negotiated non-streaming 200 JSON without status="completed", with boolean encrypted_content:false, or non-array output MUST fail validation
	for _, badJSON := range []string{
		`{"id":"resp_1","usage":{"input_tokens":5,"output_tokens":1},"output":[{"type":"compaction","encrypted_content":"siwc-compact-ok"}]}`,
		`{"id":"resp_2","status":"incomplete","usage":{"input_tokens":5,"output_tokens":1},"output":[{"type":"compaction","encrypted_content":"siwc-compact-ok"}]}`,
		`{"id":"resp_3","status":"completed","usage":{"input_tokens":5,"output_tokens":1},"output":[{"type":"compaction"}]}`,
		`{"id":"resp_4","status":"completed","usage":{"input_tokens":5,"output_tokens":1},"output":[{"type":"compaction","encrypted_content":false}]}`,
		`{"id":"resp_4b","status":"completed","usage":{"input_tokens":5,"output_tokens":1},"output":[{"type":"compaction","encrypted_content":false,"summary":[{"type":"summary_text","text":"summary cannot substitute ciphertext"}]}]}`,
		`{"id":"resp_4c","status":"completed","usage":{"input_tokens":5,"output_tokens":1},"output":[{"type":"compaction","encrypted_content":"   ","summary":"non-empty summary"}]}`,
		`{"id":"resp_5","status":"completed","usage":{"input_tokens":5,"output_tokens":1},"output":{"type":"compaction","encrypted_content":"siwc-compact-ok"}}`,
	} {
		wBad := httptest.NewRecorder()
		cBad, _ := gin.CreateTestContext(wBad)
		cBad.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", nil)
		cBad.Set(compactRouteNegotiatedKey, true)
		rBad := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(badJSON))}
		_, errBad := svc.handleNonStreamingResponse(ctx, rBad, cBad, emptyHostTarget, "gpt-6-sol", "gpt-6-sol")
		require.ErrorContains(t, errBad, "without a completed checkpoint", badJSON)
		require.False(t, wBad.Flushed && wBad.Code == http.StatusOK && wBad.Body.Len() > 0)
	}
	wGood := httptest.NewRecorder()
	cGood, _ := gin.CreateTestContext(wGood)
	cGood.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", nil)
	cGood.Set(compactRouteNegotiatedKey, true)
	rGood := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"id":"resp_ok","status":"completed","usage":{"input_tokens":5,"output_tokens":1},"output":[{"type":"compaction","encrypted_content":"siwc-compact-ok"}]}`))}
	_, errGood := svc.handleNonStreamingResponse(ctx, rGood, cGood, emptyHostTarget, "gpt-6-sol", "gpt-6-sol")
	require.NoError(t, errGood)
	require.Equal(t, "response.compaction", gjson.GetBytes(wGood.Body.Bytes(), "object").String())

	// 5b. Compaction checkpoint emitted ONLY in response.done (and data-only SSE without event header) MUST register producer and preflight-degrade on peer gAAAAA account!
	relayNativeA := &Account{ID: 9003, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{"base_url": "https://relay-native-a.example.com"}}
	svc.observeOpenAICompaction(ctx, 32, relayNativeA, []byte(`{"type":"response.done","response":{"id":"resp_done_1","output":[{"type":"compaction","encrypted_content":"gAAAAABonlyInResponseDone142xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}]}}`), "response.done")
	svc.observeOpenAICompaction(ctx, 32, relayNativeA, []byte(`{"type":"response.done","response":{"id":"resp_done_2","output":[{"type":"compaction","encrypted_content":"gAAAAABdataOnlyResponseDone142xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}]}}`), "")
	for _, foreignDoneTok := range []string{"gAAAAABonlyInResponseDone142xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", "gAAAAABdataOnlyResponseDone142xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"} {
		turnBody := []byte(`{"input":[{"type":"compaction","encrypted_content":"` + foreignDoneTok + `"},{"role":"user","content":"next"}]}`)
		degOut, degN, degErr := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, oauthTarget, turnBody, openAICompactionWire{})
		require.NoError(t, degErr)
		require.Equal(t, 1, degN, foreignDoneTok)
		require.NotContains(t, string(degOut), foreignDoneTok)
	}

	// 5c. Compatibility & secondary entrypoints MUST NOT retry or fallback when error body is incomplete OR reports positive output_tokens
	wCompat := httptest.NewRecorder()
	cCompat, _ := gin.CreateTestContext(wCompat)
	cCompat.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	respOut400 := &http.Response{
		StatusCode: http.StatusBadRequest,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(`{"error":{"code":"previous_response_not_found","message":"previous_response_id not found","usage":{"output_tokens":3}}}`)),
	}
	rb400, _, comp400, _ := svc.readOpenAICompatHTTPError(respOut400, false)
	require.False(t, comp400)
	require.False(t, openAICompatAttemptMayReplay(ctx, cCompat, comp400, rb400))

	// 5d. Secondary handleCompatErrorResponse (Chat Completions & Messages) MUST NOT return UpstreamFailoverError on 403 organization_suspended with output_tokens > 0
	for _, useAnthropic := range []bool{false, true} {
		wSec := httptest.NewRecorder()
		cSec, _ := gin.CreateTestContext(wSec)
		cSec.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		resp403 := &http.Response{
			StatusCode: http.StatusForbidden,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"error":{"code":"organization_suspended","message":"Organization suspended"},"usage":{"input_tokens":5,"output_tokens":2}}`)),
		}
		rb403, msg403 := svc.readOpenAIUpstreamError(resp403)
		require.Nil(t, svc.failoverOpenAIUpstreamHTTPError(ctx, cSec, emptyHostTarget, resp403, rb403, msg403, "gpt-6-sol"))
		var errSec error
		if useAnthropic {
			_, errSec = svc.handleAnthropicErrorResponse(resp403, cSec, emptyHostTarget, "gpt-6-sol")
		} else {
			_, errSec = svc.handleChatCompletionsErrorResponse(resp403, cSec, emptyHostTarget, "gpt-6-sol")
		}
		require.Error(t, errSec)
		require.False(t, errors.As(errSec, &failoverErr), "secondary compat error handler must not failover after output_tokens > 0")
	}

	// 5e. Secondary handleOpenAIImagesErrorResponse MUST NOT return UpstreamFailoverError on OAuth 429 Retry-After:1 with output_tokens > 0
	wImg := httptest.NewRecorder()
	cImg, _ := gin.CreateTestContext(wImg)
	cImg.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
	respImg429 := &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Header:     http.Header{"Content-Type": []string{"application/json"}, "Retry-After": []string{"1"}},
		Body:       io.NopCloser(strings.NewReader(`{"error":{"code":"rate_limit_exceeded","message":"Rate limit"},"usage":{"input_tokens":10,"output_tokens":1}}`)),
	}
	_, errImg := svc.handleOpenAIImagesErrorResponse(ctx, respImg429, cImg, oauthTarget, "gpt-image-1")
	require.Error(t, errImg)
	require.False(t, errors.As(errImg, &failoverErr), "secondary images error handler must not retry/failover after output_tokens > 0")

	// 5f. Truncated >limit 404 JSON with leading usage.output_tokens > 0 on unknown-capability APIKey account MUST NOT fallback to raw /chat/completions
	trunc404 := `{"usage":{"input_tokens":8,"output_tokens":3},"error":{"code":"not_found","message":"` + strings.Repeat("x", int(openAIUpstreamErrorBodyReadLimitForConfig(nil))+512) + `"}}`
	wProbe := httptest.NewRecorder()
	cProbe, _ := gin.CreateTestContext(wProbe)
	cProbe.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	respProbe404 := &http.Response{
		StatusCode: http.StatusNotFound,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(trunc404)),
	}
	rbProbe, _, compProbe := svc.readOpenAIUpstreamErrorWithCompleteness(respProbe404)
	require.False(t, compProbe)
	require.True(t, rawOrValidBodyReportsOutputProgress(rbProbe))
	require.False(t, openAICompatRouteProbeMayFallback(ctx, cProbe, respProbe404, rbProbe))

	// 5g. Truncated >limit 404 JSON with choices[].message.content / tool_calls / mid-string truncation (NO usage!) MUST block unknown-capability /chat/completions fallback
	for _, truncChoices := range []string{
		`{"choices":[{"index":0,"message":{"role":"assistant","content":"already generated text"}}],"error":{"message":"` + strings.Repeat("p", int(openAIUpstreamErrorBodyReadLimitForConfig(nil))+512),
		`{"choices":[{"index":0,"message":{"role":"assistant","content":"mid-string-` + strings.Repeat("q", int(openAIUpstreamErrorBodyReadLimitForConfig(nil))+512),
		`{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"sh","arguments":"` + strings.Repeat("r", int(openAIUpstreamErrorBodyReadLimitForConfig(nil))+512),
		`{"choices":[{"index":0,"delta":{"reasoning_content":"thought-` + strings.Repeat("s", int(openAIUpstreamErrorBodyReadLimitForConfig(nil))+512),
	} {
		wCh := httptest.NewRecorder()
		cCh, _ := gin.CreateTestContext(wCh)
		cCh.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hi"}]}`))
		upCh := &httpUpstreamRecorder{responses: []*http.Response{
			{StatusCode: http.StatusNotFound, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(truncChoices))},
			{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"id":"chatcmpl-2","choices":[{"message":{"role":"assistant","content":"second"}}]}`))},
		}}
		svcCh := openAIClientToolsTestService(upCh)
		acctCh := &Account{ID: 288, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, Credentials: map[string]any{"api_key": "sk-ch"}}
		_, _ = svcCh.ForwardAsChatCompletions(ctx, cCh, acctCh, []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hi"}]}`), "", "")
		require.Len(t, upCh.requests, 1, "truncated 404 with choices output must not replay to raw /chat/completions")
	}

	// 5h. isStructurallyValidCompactionEncryptedContent MUST reject invalid/malformed ciphertexts in BOTH checkpoint validation AND producer registration
	for _, badCipher := range []string{
		"", "   ", "short", "null", "false", "true", "undefined", "error", "invalid", "redacted",
		"{}", `{"err":1}`, "[1,2,3,4,5]", "has space inside", " siwc-compact-pad ",
		"gAAAAA", "gAAAAAB$bad$", "c2c:", "c2c:v1:", "c2c:v1:ab", "c2c:bad:payload", "siwc-compact", ":leadingcolon123",
	} {
		require.False(t, isStructurallyValidCompactionEncryptedContent(badCipher), "must reject %q", badCipher)
		cNeg := newOpenAICompactFallbackTestContext(t, "/v1/responses/compact")
		cNeg.Set(compactRouteNegotiatedKey, true)
		badFinal, _ := json.Marshal(map[string]any{
			"id": "resp_bad_cipher", "status": "completed",
			"output": []any{map[string]any{"type": "compaction", "encrypted_content": badCipher, "summary": "non-empty summary"}},
		})
		_, errNeg := finishNegotiatedOpenAICompact(cNeg, "response.completed", badFinal)
		require.Error(t, errNeg, "negotiated compact must reject %q", badCipher)
		evtBad, _ := json.Marshal(map[string]any{
			"type": "response.output_item.done",
			"item": map[string]any{"type": "compaction", "encrypted_content": badCipher, "summary": "non-empty summary"},
		})
		svc.observeOpenAICompaction(ctx, 32, oauthTarget, evtBad, "response.output_item.done")
		if badCipher != "" {
			require.Zero(t, svc.compactionProducer(ctx, 32, badCipher, nil).AccountID, "producer must not register %q", badCipher)
		}
	}
	for _, goodCipher := range []string{
		"siwc-compact-ok", "c2c:v1:abc", "gAAAAABValidNativeOpenAICheckpointxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", strings.Repeat("a", 32),
	} {
		require.True(t, isStructurallyValidCompactionEncryptedContent(goodCipher), "must accept %q", goodCipher)
	}

	// 5i. Explicit /v1/responses/compact receiving 502 w6_settlement_pending or generic 502 MUST NOT return UpstreamFailoverError in EITHER Forward OR Passthrough
	for _, ptMode := range []bool{false, true} {
		for _, errPayload := range []string{
			`{"error":{"code":"w6_settlement_pending","message":"settlement pending"}}`,
			`{"error":{"message":"bad gateway"}}`,
		} {
			bodyCmp := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
			recCmp := httptest.NewRecorder()
			cCmp, _ := gin.CreateTestContext(recCmp)
			cCmp.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(bodyCmp))
			upCmp := &httpUpstreamRecorder{responses: []*http.Response{
				{StatusCode: http.StatusBadGateway, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(errPayload))},
				{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"object":"response.compaction","output":[{"type":"compaction","encrypted_content":"c2c:v1:backup"}]}`))},
			}}
			svcCmp := openAIClientToolsTestService(upCmp)
			acctCmp := &Account{ID: 9001, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, Credentials: map[string]any{"api_key": "sk-252", "base_url": "https://relay-siwc.example.com"}, Extra: map[string]any{"openai_passthrough": ptMode}}
			_, errCmp := svcCmp.Forward(ctx, cCmp, acctCmp, bodyCmp)
			require.False(t, errors.As(errCmp, &failoverErr), "compact 502 must not failover (passthrough=%v, body=%s)", ptMode, errPayload)
			require.Len(t, upCmp.requests, 1, "compact 502 must not replay (passthrough=%v)", ptMode)
		}
	}

	// 5j. Continuation preflight MUST degrade empty string, null, boolean, missing, or invalid encrypted_content compaction items (and fail-closed if no visible context)
	for _, badCont := range []string{
		`{"input":[{"type":"compaction","encrypted_content":""},{"role":"user","content":"continue"}]}`,
		`{"input":[{"type":"compaction","encrypted_content":null,"summary":"saved summary"},{"role":"user","content":"continue"}]}`,
		`{"input":[{"type":"compaction","encrypted_content":false},{"role":"user","content":"continue"}]}`,
		`{"input":[{"type":"compaction"},{"role":"user","content":"continue"}]}`,
		`{"input":[{"type":"compaction","encrypted_content":"short"},{"role":"user","content":"continue"}]}`,
	} {
		degBad, nBad, errBad := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, oauthTarget, []byte(badCont), openAICompactionWire{})
		require.NoError(t, errBad, badCont)
		require.Equal(t, 1, nBad, badCont)
		require.Equal(t, "message", gjson.GetBytes(degBad, "input.0.type").String(), badCont)
	}
	_, _, errNoHist := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, oauthTarget, []byte(`{"input":[{"type":"compaction","encrypted_content":null}]}`), openAICompactionWire{})
	require.ErrorIs(t, errNoHist, errCompactionHistory)

	// 5k. Complete JSON carrying response.*.delta with non-empty delta (and NO usage) MUST be recognized as output progress and block Forward failover
	for _, deltaJSON := range []string{
		`{"type":"response.output_text.delta","delta":"partial answer"}`,
		`{"type":"response.audio.delta","delta":"AAAA"}`,
	} {
		require.True(t, openAIEncryptedRejectionHasOutputUsage([]byte(deltaJSON)), deltaJSON)
		recD := httptest.NewRecorder()
		cD, _ := gin.CreateTestContext(recD)
		cD.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","input":"hi"}`))
		upD := &httpUpstreamRecorder{responses: []*http.Response{
			{StatusCode: http.StatusInternalServerError, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(deltaJSON))},
		}}
		svcD := openAIClientToolsTestService(upD)
		acctD := &Account{ID: 299, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, Credentials: map[string]any{"api_key": "sk-d"}}
		_, errD := svcD.Forward(ctx, cD, acctD, []byte(`{"model":"gpt-5.4","input":"hi"}`))
		require.False(t, errors.As(errD, &failoverErr), "complete delta JSON must block failover: %s", deltaJSON)
		require.Len(t, upD.requests, 1)
	}

	// 5l. Mid-token/prefix pending & settlement codes + Agent Identity 401 on /v1/responses/compact MUST block BOTH same-account replay and failover across Forward and Passthrough
	require.False(t, isOpenAICompactAmbiguousUpstreamFailure(nil, "/v1/responses/compact", http.StatusTooManyRequests, []byte(`{"error":{"code":"spending_limit_reached","message":"quota"}}`)))
	require.True(t, isOpenAICompactAmbiguousUpstreamFailure(nil, "/v1/responses/compact", http.StatusServiceUnavailable, []byte(`{"error":{"code":"execution_pending_confirmation","message":"confirm pending"}}`)))
	for _, ptMode := range []bool{false, true} {
		for _, tc := range []struct {
			status  int
			payload string
		}{
			{http.StatusServiceUnavailable, `{"error":{"code":"execution_pending_confirmation","message":"settlement confirmation pending"}}`},
			{http.StatusInternalServerError, `{"code":"pending_settlement","message":"flat pending settlement"}`},
		} {
			bodyCmp := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
			recCmp := httptest.NewRecorder()
			cCmp, _ := gin.CreateTestContext(recCmp)
			cCmp.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(bodyCmp))
			upCmp := &httpUpstreamRecorder{responses: []*http.Response{
				{StatusCode: tc.status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(tc.payload))},
				{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"object":"response.compaction","output":[{"type":"compaction","encrypted_content":"c2c:v1:backup"}]}`))},
			}}
			svcCmp := openAIClientToolsTestService(upCmp)
			acctCmp := &Account{ID: 9001, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, Credentials: map[string]any{"api_key": "sk-252", "base_url": "https://relay-siwc.example.com"}, Extra: map[string]any{"openai_passthrough": ptMode}}
			_, errCmp := svcCmp.Forward(ctx, cCmp, acctCmp, bodyCmp)
			require.False(t, errors.As(errCmp, &failoverErr), "compact pending/settlement must not failover (passthrough=%v, status=%d, body=%s)", ptMode, tc.status, tc.payload)
			require.Len(t, upCmp.requests, 1, "compact pending/settlement must not replay (passthrough=%v, status=%d)", ptMode, tc.status)
		}

		// Agent Identity 401 with settlement/pending code + task-invalid text on /v1/responses/compact MUST NOT run task recovery or replay
		agKey, agPriv := newTestAgentIdentityKey(t)
		acctAg := &Account{
			ID: 295, Name: "agent-compact-ambiguous", Platform: PlatformOpenAI, Type: AccountTypeOAuth,
			Status: StatusActive, Schedulable: true, Concurrency: 1,
			Credentials: map[string]any{
				"auth_mode": OpenAIAuthModeAgentIdentity, "agent_runtime_id": agKey.runtimeID,
				"agent_private_key": agPriv, "task_id": agKey.taskID, "chatgpt_account_id": "acct-ag-compact",
			},
			Extra: map[string]any{"openai_passthrough": ptMode},
		}
		agRepo := &agentIdentityForwardRepo{account: acctAg}
		agRegisterCalls := 0
		agServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			agRegisterCalls++
			_, _ = io.WriteString(w, `{"task_id":"task-recovered"}`)
		}))
		oldAgBase := openAIAgentIdentityAuthAPIBaseURL
		openAIAgentIdentityAuthAPIBaseURL = agServer.URL
		func() {
			defer agServer.Close()
			defer func() { openAIAgentIdentityAuthAPIBaseURL = oldAgBase }()
			for _, agBody := range []string{
				`{"error":{"code":"w6_settlement_pending","message":"task_id is invalid"}}`,
				`{"error":{"code":"execution_pending_confirmation","message":"task expired"}}`,
			} {
				bodyAg := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
				recAg := httptest.NewRecorder()
				cAg, _ := gin.CreateTestContext(recAg)
				cAg.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(bodyAg))
				upAg := &httpUpstreamRecorder{responses: []*http.Response{
					{StatusCode: http.StatusUnauthorized, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(agBody))},
					{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"object":"response.compaction","output":[{"type":"compaction","encrypted_content":"gAAAAABrecoveredxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}]}`))},
				}}
				svcAg := &OpenAIGatewayService{cfg: &config.Config{Security: config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{Enabled: false}}}, accountRepo: agRepo, httpUpstream: upAg}
				_, errAg := svcAg.Forward(ctx, cAg, acctAg, bodyAg)
				require.False(t, errors.As(errAg, &failoverErr), "agent identity compact 401 ambiguous must not failover (passthrough=%v, body=%s)", ptMode, agBody)
				require.Len(t, upAg.requests, 1, "agent identity compact 401 ambiguous must not replay (passthrough=%v, body=%s)", ptMode, agBody)
				require.Zero(t, agRegisterCalls, "agent identity compact 401 ambiguous must not re-register task (passthrough=%v, body=%s)", ptMode, agBody)
			}
		}()
	}

	// 5m. Empty/whitespace/opaque user or assistant messages beside summary-less invalid/foreign compaction MUST fail closed with errCompactionHistory (HTTP 400, 0 upstream requests)
	for _, noVisibleBody := range []string{
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"short"},{"role":"user","content":""}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"short"},{"role":"user","content":"   \n\t "}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"short"},{"type":"message","role":"user","content":[]}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"short"},{"type":"message","role":"user","content":[{"type":"input_text","text":""}]}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"user","content":[{"type":"input_text","text":"   "}]}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":""}]}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"user","content":[{"type":"encrypted_content","data":"opaque"}]}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"user","content":[{"type":"input_image"}]}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"user","content":[{}]}]}`,
	} {
		_, _, errNoVis := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, oauthTarget, []byte(noVisibleBody), openAICompactionWire{})
		require.ErrorIs(t, errNoVis, errCompactionHistory, noVisibleBody)

		for _, nvPt := range []bool{false, true} {
			upNV := &httpUpstreamRecorder{}
			svcNV := openAIClientToolsTestService(upNV)
			recNV := httptest.NewRecorder()
			cNV, _ := gin.CreateTestContext(recNV)
			cNV.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(noVisibleBody))
			gidNV := int64(32)
			cNV.Set("api_key", &APIKey{GroupID: &gidNV})
			acctNV := &Account{ID: 259, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32}, Credentials: map[string]any{"access_token": "tok-259", "chatgpt_account_id": "acct-nv"}, Extra: map[string]any{"openai_passthrough": nvPt}}
			_, errNV := svcNV.Forward(ctx, cNV, acctNV, []byte(noVisibleBody))
			require.ErrorIs(t, errNV, errCompactionHistory, "pt=%v body=%s", nvPt, noVisibleBody)
			require.Equal(t, http.StatusBadRequest, recNV.Code, "pt=%v body=%s", nvPt, noVisibleBody)
			require.Empty(t, upNV.requests, "zero upstream forwarding allowed without visible history (pt=%v): %s", nvPt, noVisibleBody)
		}
	}
	degImg, nImg, errImg := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, oauthTarget, []byte(`{"input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"user","content":[{"type":"input_image","file_id":"file_abc"}]}]}`), openAICompactionWire{})
	require.NoError(t, errImg)
	require.Equal(t, 1, nImg)
	require.NotContains(t, string(degImg), "c2c:v1:foreign123")

	// 5n. Shadowed compact error codes & bodyless/opaque agent_message beside summary-less invalid/foreign compaction
	for _, ptMode := range []bool{false, true} {
		for _, tc := range []struct {
			status  int
			payload string
		}{
			{http.StatusServiceUnavailable, `{"code":"w6_settlement_pending","error":{"code":"server_error","message":"inner shadows outer"}}`},
			{http.StatusInternalServerError, `{"error":{"code":"upstream_error","message":"{\"code\":\"execution_pending_confirmation\"}"}}`},
		} {
			bodySh := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
			recSh := httptest.NewRecorder()
			cSh, _ := gin.CreateTestContext(recSh)
			cSh.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(bodySh))
			upSh := &httpUpstreamRecorder{responses: []*http.Response{
				{StatusCode: tc.status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(tc.payload))},
				{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"object":"response.compaction","output":[{"type":"compaction","encrypted_content":"c2c:v1:backup"}]}`))},
			}}
			svcSh := openAIClientToolsTestService(upSh)
			acctSh := &Account{ID: 9001, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, Credentials: map[string]any{"api_key": "sk-252", "base_url": "https://relay-siwc.example.com"}, Extra: map[string]any{"openai_passthrough": ptMode}}
			_, errSh := svcSh.Forward(ctx, cSh, acctSh, bodySh)
			require.False(t, errors.As(errSh, &failoverErr), "shadowed compact settlement/pending must not failover (pt=%v, body=%s)", ptMode, tc.payload)
			require.Len(t, upSh.requests, 1, "shadowed compact settlement/pending must not replay (pt=%v, body=%s)", ptMode, tc.payload)
		}

		// Shadowed 502 with outer settlement code + inner route_not_found MUST NOT fall back to /responses compaction_trigger
		recRF := httptest.NewRecorder()
		cRF, _ := gin.CreateTestContext(recRF)
		cRF.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", nil)
		_, okRF := prepareOpenAICompactRouteFallback(ctx, cRF, []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact"}]}`), http.StatusBadGateway, []byte(`{"code":"w6_settlement_pending","error":{"code":"route_not_found","message":"mixed"}}`))
		require.False(t, okRF)

		// Agent Identity 401 with outer execution_pending_confirmation + inner invalid_task_id
		agKey2, agPriv2 := newTestAgentIdentityKey(t)
		acctAg2 := &Account{
			ID: 296, Name: "agent-compact-shadow", Platform: PlatformOpenAI, Type: AccountTypeOAuth,
			Status: StatusActive, Schedulable: true, Concurrency: 1,
			Credentials: map[string]any{
				"auth_mode": OpenAIAuthModeAgentIdentity, "agent_runtime_id": agKey2.runtimeID,
				"agent_private_key": agPriv2, "task_id": agKey2.taskID, "chatgpt_account_id": "acct-ag-shadow",
			},
			Extra: map[string]any{"openai_passthrough": ptMode},
		}
		agRepo2 := &agentIdentityForwardRepo{account: acctAg2}
		agRegisterCalls2 := 0
		agServer2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			agRegisterCalls2++
			_, _ = io.WriteString(w, `{"task_id":"task-recovered"}`)
		}))
		oldAgBase2 := openAIAgentIdentityAuthAPIBaseURL
		openAIAgentIdentityAuthAPIBaseURL = agServer2.URL
		func() {
			defer agServer2.Close()
			defer func() { openAIAgentIdentityAuthAPIBaseURL = oldAgBase2 }()
			bodyAg2 := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
			recAg2 := httptest.NewRecorder()
			cAg2, _ := gin.CreateTestContext(recAg2)
			cAg2.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(bodyAg2))
			upAg2 := &httpUpstreamRecorder{responses: []*http.Response{
				{StatusCode: http.StatusUnauthorized, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"code":"execution_pending_confirmation","error":{"code":"invalid_task_id","message":"task_id is invalid"}}`))},
				{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"object":"response.compaction","output":[{"type":"compaction","encrypted_content":"gAAAAABrecoveredxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}]}`))},
			}}
			svcAg2 := &OpenAIGatewayService{cfg: &config.Config{Security: config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{Enabled: false}}}, accountRepo: agRepo2, httpUpstream: upAg2}
			_, errAg2 := svcAg2.Forward(ctx, cAg2, acctAg2, bodyAg2)
			require.False(t, errors.As(errAg2, &failoverErr), "shadowed agent identity 401 must not failover (pt=%v)", ptMode)
			require.Len(t, upAg2.requests, 1, "shadowed agent identity 401 must not replay (pt=%v)", ptMode)
			require.Zero(t, agRegisterCalls2, "shadowed agent identity 401 must not re-register task (pt=%v)", ptMode)
		}()
	}

	for _, emptyAgentBody := range []string{
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"short"},{"type":"agent_message","role":"assistant","content":[]}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"agent_message","role":"assistant","content":[{"type":"output_text","text":"   "}]}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"agent_message","role":"assistant","encrypted_content":"opaque-agent-task"}]}`,
		`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"agent_message","role":"assistant","content":[{"type":"encrypted_content","data":"opaque"}]}]}`,
	} {
		_, _, errEA := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, oauthTarget, []byte(emptyAgentBody), openAICompactionWire{})
		require.ErrorIs(t, errEA, errCompactionHistory, emptyAgentBody)
		for _, nvPt := range []bool{false, true} {
			upEA := &httpUpstreamRecorder{}
			svcEA := openAIClientToolsTestService(upEA)
			recEA := httptest.NewRecorder()
			cEA, _ := gin.CreateTestContext(recEA)
			cEA.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(emptyAgentBody))
			gidEA := int64(32)
			cEA.Set("api_key", &APIKey{GroupID: &gidEA})
			acctEA := &Account{ID: 259, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32}, Credentials: map[string]any{"access_token": "tok-259", "chatgpt_account_id": "acct-ea"}, Extra: map[string]any{"openai_passthrough": nvPt}}
			_, errFwdEA := svcEA.Forward(ctx, cEA, acctEA, []byte(emptyAgentBody))
			require.ErrorIs(t, errFwdEA, errCompactionHistory, "pt=%v body=%s", nvPt, emptyAgentBody)
			require.Equal(t, http.StatusBadRequest, recEA.Code, "pt=%v body=%s", nvPt, emptyAgentBody)
			require.Empty(t, upEA.requests, "zero upstream forwarding for bodyless agent_message (pt=%v): %s", nvPt, emptyAgentBody)
		}
	}
	degAgentVis, nAgentVis, errAgentVis := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, oauthTarget, []byte(`{"model":"gpt-5.4","instructions":"sys","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"agent_message","role":"assistant","content":[{"type":"output_text","text":"visible agent answer"}]}]}`), openAICompactionWire{})
	require.NoError(t, errAgentVis)
	require.Equal(t, 1, nAgentVis)
	require.NotContains(t, string(degAgentVis), "c2c:v1:foreign123")

	// 6. Non-streaming WS receiving EITHER semantic text delta OR compaction output_item.done (without usage!) then EOF/overload MUST NOT reconnect or fail over
	for _, firstFrame := range []string{
		`{"type":"response.output_text.delta","delta":"partial","sequence_number":1}`,
		`{"type":"response.output_item.done","item":{"type":"compaction","id":"cmp_1","encrypted_content":"siwc-compact-live"}}`,
	} {
		wsCfg := &config.Config{}
		wsCfg.Security.URLAllowlist.Enabled = false
		wsCfg.Gateway.OpenAIWS.Enabled = true
		wsCfg.Gateway.OpenAIWS.APIKeyEnabled = true
		wsCfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
		wsCfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
		wsCfg.Gateway.OpenAIWS.MaxIdlePerAccount = 2
		wsCfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
		wsCfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
		wsCfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 5
		wsCfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3
		captureConn := &openAIWSCaptureConn{events: [][]byte{[]byte(firstFrame)}}
		dialer := &openAIWSCaptureDialer{conn: captureConn}
		wsPool := newOpenAIWSConnPool(wsCfg)
		wsPool.setClientDialerForTest(dialer)
		wsSvc := &OpenAIGatewayService{
			cfg:              wsCfg,
			openaiWSResolver: NewOpenAIWSProtocolResolver(wsCfg),
			openaiWSPool:     wsPool,
			toolCorrector:    NewCodexToolCorrector(),
		}
		wsAcct := &Account{
			ID: 262, Name: "ws-nonstream-output-eof", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
			Status: StatusActive, Schedulable: true, Concurrency: 2, GroupIDs: []int64{32},
			Credentials: map[string]any{"api_key": "sk-test"},
			Extra:       map[string]any{"responses_websockets_v2_enabled": true},
		}
		wWS := httptest.NewRecorder()
		cWS, _ := gin.CreateTestContext(wWS)
		cWS.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		gid := int64(32)
		cWS.Set("api_key", &APIKey{GroupID: &gid})
		resWS, errWS := wsSvc.Forward(ctx, cWS, wsAcct, []byte(`{"model":"gpt-5.6-sol","stream":false,"input":"hello"}`))
		require.Error(t, errWS, firstFrame)
		require.Nil(t, resWS, firstFrame)
		require.Equal(t, 1, dialer.DialCount(), "must not reconnect WS after output: %s", firstFrame)
		require.Len(t, captureConn.writes, 1, "must not resend WS request after output: %s", firstFrame)
		require.False(t, errors.As(errWS, &failoverErr), "must not trigger account failover after output: %s", firstFrame)
	}
	// 7. V17.11: real transport unsent proof, negotiated compact second-hop fail-closed,
	// /v1/chat/completions Responses-shape + early non-Responses preflight, non-string field guard,
	// and data.type/response.code settlement_pending ambiguity guards.
	defer setOpenAICompactionPlanAGroupsForTest("*")()

	// 7a. Post-send TCP reset/EOF over real net.Listen + http.Transport MUST NOT failover (Forward & Passthrough)
	for _, ptMode := range []bool{false, true} {
		ln, lErr := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, lErr)
		seenCh := make(chan struct{}, 1)
		go func(listener net.Listener) {
			conn, aErr := listener.Accept()
			if aErr != nil {
				return
			}
			buf := make([]byte, 256)
			_, _ = conn.Read(buf)
			seenCh <- struct{}{}
			_ = conn.Close()
		}(ln)
		tr := &http.Transport{DisableKeepAlives: true}
		cl := &http.Client{Transport: tr}
		var upCalls int
		upReal := v17HTTPUpstreamFunc(func(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
			upCalls++
			return cl.Do(req)
		})
		svcReal := &OpenAIGatewayService{
			cfg:          &config.Config{Security: config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{Enabled: false, AllowInsecureHTTP: true}}},
			httpUpstream: upReal,
		}
		acctReal := &Account{
			ID: 263, Name: "real-post-send-eof", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
			Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
			Credentials: map[string]any{"api_key": "sk-test", "base_url": "http://" + ln.Addr().String()},
			Extra:       map[string]any{"openai_passthrough": ptMode},
		}
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		compactReq := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(compactReq))
		_, fwdErr := svcReal.Forward(ctx, c, acctReal, compactReq)
		_ = ln.Close()
		select {
		case <-seenCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("listener never received connection (pt=%v, fwdErr=%v)", ptMode, fwdErr)
		}
		tr.CloseIdleConnections()
		require.Error(t, fwdErr)
		require.Equal(t, 1, upCalls)
		require.False(t, errors.As(fwdErr, &failoverErr), "post-send compact EOF must not failover (pt=%v)", ptMode)
		require.Equal(t, http.StatusBadGateway, rec.Code, "pt=%v", ptMode)
	}

	// 7b. Pre-connect dial ECONNREFUSED on hop 1 /v1/responses/compact MUST still preserve failover
	{
		lnClosed, lErr := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, lErr)
		closedAddr := lnClosed.Addr().String()
		_ = lnClosed.Close()
		trClosed := &http.Transport{DisableKeepAlives: true}
		clClosed := &http.Client{Transport: trClosed}
		var dialCalls int
		upDial := v17HTTPUpstreamFunc(func(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
			dialCalls++
			return clClosed.Do(req)
		})
		svcDial := &OpenAIGatewayService{
			cfg:          &config.Config{Security: config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{Enabled: false, AllowInsecureHTTP: true}}},
			httpUpstream: upDial,
		}
		acctDial := &Account{
			ID: 264, Name: "pre-connect-dial-refused", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
			Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
			Credentials: map[string]any{"api_key": "sk-test", "base_url": "http://" + closedAddr},
		}
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		compactReq := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(compactReq))
		_, dialErr := svcDial.Forward(ctx, c, acctDial, compactReq)
		trClosed.CloseIdleConnections()
		require.Equal(t, 1, dialCalls)
		var foErr *UpstreamFailoverError
		require.True(t, errors.As(dialErr, &foErr), "pre-connect hop-1 dial refusal should still allow failover")
	}

	// 7c. Negotiated compact (404 -> /v1/responses): second-hop plain 502 / SSE response.failed / pre-connect error MUST stay fail-closed on same account
	for _, ptMode := range []bool{false, true} {
		for _, secondResp := range []*http.Response{
			{StatusCode: http.StatusBadGateway, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"bad_gateway","message":"upstream 502"}}`))},
			{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"server_error\",\"message\":\"transient\"}}}\n\n"))},
			{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_partial\",\"status\":\"in_progress\"}}\n\n"))},
		} {
			upNeg := &httpUpstreamRecorder{responses: []*http.Response{
				{StatusCode: http.StatusNotFound, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"route_not_found"}}`))},
				secondResp,
			}}
			svcNeg := openAIClientToolsTestService(upNeg)
			acctNeg := &Account{
				ID: 265, Name: "neg-compact-second-hop", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
				Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
				Credentials: map[string]any{"api_key": "sk-test"},
				Extra:       map[string]any{"openai_passthrough": ptMode},
			}
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			compactReq := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(compactReq))
			_, errNeg := svcNeg.Forward(ctx, c, acctNeg, compactReq)
			require.Error(t, errNeg)
			require.Len(t, upNeg.requests, 2, "must stay at exact 2 hops (pt=%v)", ptMode)
			require.True(t, IsOpenAICompactRouteNegotiated(c))
			require.False(t, errors.As(errNeg, &failoverErr), "negotiated compact second hop must not failover (pt=%v)", ptMode)
		}
	}

	// 7d. Responses-shaped /v1/chat/completions & early non-Responses Forward routes MUST run preflight (400 or degraded)
	gid7d := int64(32)
	for _, targetAcct := range []*Account{
		{ID: 266, Name: "cc-resp", Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32}, Credentials: map[string]any{"api_key": "sk-test"}},
		{ID: 267, Name: "cc-chat", Platform: PlatformDeepseek, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32}, Credentials: map[string]any{"api_key": "ds-test", "api_protocol": APIProtocolChatCompletions}},
		{ID: 273, Name: "cc-adapt", Platform: PlatformZhipu, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32}, Credentials: map[string]any{"api_key": "zp-test", "api_protocol": APIProtocolAdaptive}},
	} {
		for _, badBody := range []string{
			`{"model":"gpt-5.4","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"}]}`,
			`{"model":"gpt-5.4","dup":1,"dup":2,"\u0069nput":[{"\u0074ype":"\u0063ompaction","encrypted_content":"c2c:v1:foreign123"}]}`,
		} {
			upCC := &httpUpstreamRecorder{}
			svcCC := openAIClientToolsTestService(upCC)
			recCC := httptest.NewRecorder()
			cCC, _ := gin.CreateTestContext(recCC)
			cCC.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(badBody))
			cCC.Set("api_key", &APIKey{GroupID: &gid7d})
			_, errCC := svcCC.ForwardAsChatCompletions(ctx, cCC, targetAcct, []byte(badBody), "", "")
			require.ErrorIs(t, errCC, errCompactionHistory, "acct=%s body=%s", targetAcct.Name, badBody)
			require.Equal(t, http.StatusBadRequest, recCC.Code)
			require.Empty(t, upCC.requests)
		}
		// With visible history, Responses-shaped /v1/chat/completions degrades foreign compaction before upstream
		{
			visBody := []byte(`{"model":"gpt-5.4","stream":false,"input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"user","content":"visible cc continuation"}]}`)
			visResp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_cc_vis\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}]}}\n\n"))}
			proto, _ := targetAcct.Credentials["api_protocol"].(string)
			if proto == APIProtocolChatCompletions || proto == APIProtocolAdaptive {
				visResp = &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"id":"chatcmpl_vis","object":"chat.completion","choices":[{"message":{"role":"assistant","content":"ok"}}]}`))}
			}
			upVis := &httpUpstreamRecorder{responses: []*http.Response{visResp}}
			svcVis := openAIClientToolsTestService(upVis)
			recVis := httptest.NewRecorder()
			cVis, _ := gin.CreateTestContext(recVis)
			cVis.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(visBody))
			cVis.Set("api_key", &APIKey{GroupID: &gid7d})
			_, errVis := svcVis.ForwardAsChatCompletions(ctx, cVis, targetAcct, visBody, "", "")
			require.NoError(t, errVis, "acct=%s", targetAcct.Name)
			require.Len(t, upVis.requests, 1)
			require.NotContains(t, string(upVis.bodies[0]), "c2c:v1:foreign123")
		}
	}
	for _, fwdAcct := range []*Account{
		{ID: 270, Name: "fwd-cc", Platform: PlatformDeepseek, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32}, Credentials: map[string]any{"api_key": "ds-test", "api_protocol": APIProtocolChatCompletions}},
		{ID: 271, Name: "fwd-ant", Platform: PlatformDeepseek, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32}, Credentials: map[string]any{"api_key": "ds-test", "api_protocol": APIProtocolAnthropic}},
	} {
		upEarly := &httpUpstreamRecorder{}
		svcEarly := openAIClientToolsTestService(upEarly)
		recEarly := httptest.NewRecorder()
		cEarly, _ := gin.CreateTestContext(recEarly)
		badFwd := []byte(`{"model":"gpt-5.4","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"}]}`)
		cEarly.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(badFwd))
		cEarly.Set("api_key", &APIKey{GroupID: &gid7d})
		_, errEarly := svcEarly.Forward(ctx, cEarly, fwdAcct, badFwd)
		require.ErrorIs(t, errEarly, errCompactionHistory, "acct=%s", fwdAcct.Name)
		require.Equal(t, http.StatusBadRequest, recEarly.Code)
		require.Empty(t, upEarly.requests)
	}

	// 7e. Non-string JSON text/refusal/id MUST NOT count as visible history
	for _, nonStr := range []string{
		`{"model":"gpt-5.4","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"user","content":[{"type":"input_text","text":true}]}]}`,
		`{"model":"gpt-5.4","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"user","content":[{"type":"input_text","text":{}}]}]}`,
		`{"model":"gpt-5.4","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"assistant","content":[{"type":"refusal","refusal":123}]}]}`,
		`{"model":"gpt-5.4","input":[{"type":"compaction","encrypted_content":"c2c:v1:foreign123"},{"type":"message","role":"assistant","content":[{"type":"output_audio","id":false}]}]}`,
	} {
		_, _, errNS := svc.prepareOpenAICompactionPlanAPreflight(ctx, 32, oauthTarget, []byte(nonStr), openAICompactionWire{})
		require.ErrorIs(t, errNS, errCompactionHistory, nonStr)
	}

	// 7f. data.type/response.code settlement_pending + combined invalid_encrypted_content block SSE & HTTP recovery
	require.True(t, isOpenAICompactAmbiguousUpstreamFailure(nil, "/v1/responses/compact", http.StatusBadRequest, []byte(`{"data":{"type":"settlement_pending"}}`)))
	require.True(t, isOpenAICompactAmbiguousUpstreamFailure(nil, "/v1/responses/compact", http.StatusServiceUnavailable, []byte(`{"response":{"code":"execution_pending_confirmation"}}`)))
	for _, ptMode := range []bool{false, true} {
		for _, rejResp := range []*http.Response{
			{StatusCode: http.StatusBadRequest, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"data":{"type":"settlement_pending"},"error":{"code":"invalid_encrypted_content","message":"cipher mismatch"}}`))},
			{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"code\":\"execution_pending_confirmation\",\"status\":\"failed\",\"error\":{\"code\":\"invalid_encrypted_content\",\"message\":\"cipher mismatch\"}}}\n\n"))},
		} {
			upComb := &httpUpstreamRecorder{responses: []*http.Response{rejResp}}
			svcComb := openAIClientToolsTestService(upComb)
			acctComb := &Account{
				ID: 272, Name: "comb-settlement-enc", Platform: PlatformOpenAI, Type: AccountTypeOAuth,
				Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
				Credentials: map[string]any{"access_token": "tok-comb", "chatgpt_account_id": "acct-comb"},
				Extra:       map[string]any{"openai_passthrough": ptMode},
			}
			recComb := httptest.NewRecorder()
			cComb, _ := gin.CreateTestContext(recComb)
			reqComb := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"hi"},{"type":"compaction","encrypted_content":"gAAAAABvalidcipherxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}]}`)
			cComb.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(reqComb))
			_, errComb := svcComb.Forward(ctx, cComb, acctComb, reqComb)
			require.Error(t, errComb)
			require.Len(t, upComb.requests, 1, "settlement_pending+invalid_encrypted_content must not retry (pt=%v)", ptMode)
			require.False(t, errors.As(errComb, &failoverErr), "must not failover (pt=%v)", ptMode)
		}
	}
}

type v17HTTPUpstreamFunc func(*http.Request, string, int64, int) (*http.Response, error)

func (f v17HTTPUpstreamFunc) Do(req *http.Request, proxyURL string, accountID int64, accountConcurrency int) (*http.Response, error) {
	return f(req, proxyURL, accountID, accountConcurrency)
}

func (f v17HTTPUpstreamFunc) DoWithTLS(req *http.Request, proxyURL string, accountID int64, accountConcurrency int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return f(req, proxyURL, accountID, accountConcurrency)
}

func TestV17_12GatekeeperRegressions(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()
	var failoverErr *UpstreamFailoverError

	// 8a. Explicit compact MUST disable HTTP redirects and fail-closed 502 on 307/308 without re-sending POST body
	for _, ptMode := range []bool{false, true} {
		for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			for _, nativeV2 := range []bool{false, true} {
				var targetHits int
				targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					targetHits++
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"id":"resp_redir","object":"response.compaction","output":[{"type":"compaction","encrypted_content":"redir_cipher"}]}`))
				}))
				var primaryHits int
				primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					primaryHits++
					w.Header().Set("Location", targetSrv.URL)
					w.WriteHeader(status)
				}))
				cl := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
				var sawRedirectsDisabled bool
				up := v17HTTPUpstreamFunc(func(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
					sawRedirectsDisabled = HTTPUpstreamRedirectsDisabled(req.Context())
					reqCopy := req.Clone(req.Context())
					clientCopy := *cl
					if sawRedirectsDisabled {
						clientCopy.CheckRedirect = func(*http.Request, []*http.Request) error {
							return http.ErrUseLastResponse
						}
					}
					return clientCopy.Do(reqCopy)
				})
				svcRedir := &OpenAIGatewayService{
					cfg:          &config.Config{Security: config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{Enabled: false, AllowInsecureHTTP: true}}},
					httpUpstream: up,
				}
				acct := &Account{
					ID: 280, Name: "redir-compact", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
					Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
					Credentials: map[string]any{"api_key": "sk-test", "base_url": primarySrv.URL},
					Extra:       map[string]any{"openai_passthrough": ptMode},
				}
				rec := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(rec)
				path := "/v1/responses/compact"
				reqBody := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
				if nativeV2 {
					path = "/v1/responses"
					reqBody = []byte(`{"model":"gpt-5.4","stream":false,"input":[{"role":"user","content":"compact me"},{"type":"compaction_trigger"}]}`)
					MarkOpenAINativeCompactionV2(c)
				}
				c.Request = httptest.NewRequest(http.MethodPost, path, bytes.NewReader(reqBody))
				_, err := svcRedir.Forward(ctx, c, acct, reqBody)
				targetSrv.Close()
				primarySrv.Close()
				require.Error(t, err, "pt=%v status=%d nativeV2=%v", ptMode, status, nativeV2)
				require.True(t, sawRedirectsDisabled, "pt=%v status=%d nativeV2=%v", ptMode, status, nativeV2)
				require.Equal(t, 1, primaryHits, "pt=%v status=%d nativeV2=%v", ptMode, status, nativeV2)
				require.Equal(t, 0, targetHits, "redirect target must never be hit (pt=%v status=%d nativeV2=%v)", ptMode, status, nativeV2)
				require.Equal(t, http.StatusBadGateway, rec.Code, "pt=%v status=%d nativeV2=%v", ptMode, status, nativeV2)
				require.True(t, IsResponseCommitted(c), "pt=%v status=%d nativeV2=%v", ptMode, status, nativeV2)
				require.False(t, errors.As(err, &failoverErr), "pt=%v status=%d nativeV2=%v", ptMode, status, nativeV2)
			}
		}
	}

	// 8b. Negotiated compact second-hop MUST NEVER issue a 3rd request on encrypted-content SSE/HTTP or model/field retries
	for _, ptMode := range []bool{false, true} {
		for _, wantStream := range []bool{false, true} {
			for _, tc := range []struct {
				name string
				resp *http.Response
			}{
				{
					name: "sse_response_failed_encrypted",
					resp: &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"invalid_encrypted_content\",\"message\":\"cipher mismatch\"}}}\n\n"))},
				},
				{
					name: "sse_bare_error_encrypted",
					resp: &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("event: error\ndata: {\"type\":\"error\",\"error\":{\"code\":\"invalid_encrypted_content\",\"message\":\"cipher mismatch\"}}\n\n"))},
				},
				{
					name: "http_400_encrypted",
					resp: &http.Response{StatusCode: http.StatusBadRequest, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"invalid_encrypted_content","message":"cipher mismatch"}}`))},
				},
				{
					name: "http_400_model_not_found",
					resp: &http.Response{StatusCode: http.StatusBadRequest, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"model_not_found","message":"model gpt-5.4 does not exist"}}`))},
				},
			} {
				if tc.resp.Body != nil {
					b, _ := io.ReadAll(tc.resp.Body)
					tc.resp.Body = io.NopCloser(bytes.NewReader(b))
				}
				up := &httpUpstreamRecorder{responses: []*http.Response{
					{StatusCode: http.StatusNotFound, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"route_not_found"}}`))},
					tc.resp,
				}}
				svcNeg := openAIClientToolsTestService(up)
				svcNeg.cfg.Gateway.OpenAICompactModel = "gpt-5.4-mini"
				acct := &Account{
					ID: 281, Name: "neg-no-3rd-send", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
					Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
					Credentials: map[string]any{"api_key": "sk-test"},
					Extra:       map[string]any{"openai_passthrough": ptMode},
				}
				rec := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(rec)
				if wantStream {
					MarkOpenAICompactNegotiationClientStream(c)
				}
				reqBody := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"keep me"},{"type":"compaction","encrypted_content":"gAAAAABvalidcipherxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}]}`)
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(reqBody))
				_, err := svcNeg.Forward(ctx, c, acct, reqBody)
				require.Error(t, err, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
				require.Len(t, up.requests, 2, "must NEVER send 3rd request (case=%s pt=%v stream=%v)", tc.name, ptMode, wantStream)
				require.True(t, IsOpenAICompactRouteNegotiated(c))
				require.False(t, errors.As(err, &failoverErr), "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
			}
		}
	}

	// 8c. First-hop explicit compact receiving 200 SSE without response.completed MUST fail, NEVER return 200 nil
	for _, ptMode := range []bool{false, true} {
		for _, sseBody := range []string{
			"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_only_created\",\"status\":\"in_progress\"}}\n\n",
			"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_done_only\",\"status\":\"in_progress\"}}\n\ndata: [DONE]\n\n",
			"event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"resp_inc\",\"status\":\"incomplete\"}}\n\n",
		} {
			up := &httpUpstreamRecorder{responses: []*http.Response{
				{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(sseBody))},
			}}
			svcInc := openAIClientToolsTestService(up)
			acct := &Account{
				ID: 282, Name: "first-hop-incomplete-sse", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
				Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
				Credentials: map[string]any{"api_key": "sk-test"},
				Extra:       map[string]any{"openai_passthrough": ptMode},
			}
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			reqBody := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(reqBody))
			_, err := svcInc.Forward(ctx, c, acct, reqBody)
			require.Error(t, err, "pt=%v sse=%s", ptMode, sseBody)
			require.Len(t, up.requests, 1)
			require.Equal(t, http.StatusBadGateway, rec.Code, "pt=%v sse=%s", ptMode, sseBody)
			require.True(t, IsResponseCommitted(c), "pt=%v sse=%s", ptMode, sseBody)
			require.False(t, errors.As(err, &failoverErr), "pt=%v sse=%s", ptMode, sseBody)

			// Streaming MarkOpenAINativeCompactionV2 with incomplete / [DONE]-only SSE MUST also return err != nil without failover
			upSt := &httpUpstreamRecorder{responses: []*http.Response{
				{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(sseBody))},
			}}
			svcSt := openAIClientToolsTestService(upSt)
			recSt := httptest.NewRecorder()
			cSt, _ := gin.CreateTestContext(recSt)
			MarkOpenAINativeCompactionV2(cSt)
			reqSt := []byte(`{"model":"gpt-5.4","stream":true,"input":[{"role":"user","content":"compact me"},{"type":"compaction_trigger"}]}`)
			cSt.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqSt))
			_, errSt := svcSt.Forward(ctx, cSt, acct, reqSt)
			require.Error(t, errSt, "stream nativeV2 pt=%v sse=%s", ptMode, sseBody)
			require.Len(t, upSt.requests, 1)
			require.False(t, errors.As(errSt, &failoverErr), "stream nativeV2 pt=%v sse=%s", ptMode, sseBody)
		}
	}

	// 8d. WS HTTP bridge MUST strip inbound responses-websocket* beta tokens and default Accept: text/event-stream for APIKey HTTP POST upstreams
	hdrStrip := http.Header{"OpenAI-Beta": []string{"responses-websocket=v2, responses-compact=v2", "responses-websockets=2026-02-06"}}
	stripOpenAIWSHTTPBridgeWebSocketBeta(hdrStrip)
	require.Equal(t, []string{"responses-compact=v2"}, hdrStrip.Values("OpenAI-Beta"))
	stripOpenAIWSHTTPBridgeWebSocketBeta(http.Header{"OpenAI-Beta": []string{"responses-websocket=v2"}})

	hdrWSOnly := http.Header{"OpenAI-Beta": []string{"responses-websocket=v2"}}
	stripOpenAIWSHTTPBridgeWebSocketBeta(hdrWSOnly)
	require.Empty(t, hdrWSOnly.Values("OpenAI-Beta"))

	upBr := &httpUpstreamRecorder{responses: []*http.Response{
		{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_br\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}]}}\n\n")),
		},
	}}
	svcBr := openAIClientToolsTestService(upBr)
	acctBr := &Account{
		ID: 283, Name: "bridge-apikey-hdr", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
		Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
		Credentials: map[string]any{"api_key": "sk-test"},
	}
	recBr := httptest.NewRecorder()
	cBr, _ := gin.CreateTestContext(recBr)
	cBr.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
	cBr.Request.Header.Set("OpenAI-Beta", "responses-websocket=v2")
	brPayload := []byte(`{"type":"response.create","model":"gpt-5.4","store":false,"input":[{"role":"user","content":"hello bridge"}]}`)
	_, errBr := svcBr.proxyOpenAIWSHTTPBridgeTurn(ctx, cBr, acctBr, "sk-test", brPayload, len(brPayload), "gpt-5.4", "", "", "", "", 1, func([]byte) error { return nil })
	require.NoError(t, errBr)
	require.Len(t, upBr.requests, 1)
	require.Equal(t, "text/event-stream", upBr.requests[0].Header.Get("Accept"))
	require.Empty(t, upBr.requests[0].Header.Get("OpenAI-Beta"))
}

func TestV17_13GatekeeperRegressions(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()
	var failoverErr *UpstreamFailoverError

	// 9a. Responses -> Native Anthropic explicit compact MUST disable redirects, fail closed 502 on 307/308, and reject non-completed checkpoints
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		var targetHits int
		targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			targetHits++
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_r\",\"model\":\"claude-sonnet-4-6\",\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\n"))
		}))
		var primaryHits int
		primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			primaryHits++
			w.Header().Set("Location", targetSrv.URL)
			w.WriteHeader(status)
		}))
		cl := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		var sawRedirectsDisabled bool
		upAnt := v17HTTPUpstreamFunc(func(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
			sawRedirectsDisabled = HTTPUpstreamRedirectsDisabled(req.Context())
			reqCopy := req.Clone(req.Context())
			clientCopy := *cl
			if sawRedirectsDisabled {
				clientCopy.CheckRedirect = func(*http.Request, []*http.Request) error {
					return http.ErrUseLastResponse
				}
			}
			return clientCopy.Do(reqCopy)
		})
		svcAnt := &OpenAIGatewayService{
			cfg:          &config.Config{Security: config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{Enabled: false, AllowInsecureHTTP: true}}},
			httpUpstream: upAnt,
		}
		acctAnt := &Account{
			ID: 290, Name: "ant-compact-redir", Platform: PlatformKimi, Type: AccountTypeAPIKey,
			Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
			Credentials: map[string]any{"api_key": "sk-ant", "api_protocol": APIProtocolAnthropic, "base_url": primarySrv.URL},
		}
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		reqBody := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(reqBody))
		_, err := svcAnt.Forward(ctx, c, acctAnt, reqBody)
		targetSrv.Close()
		primarySrv.Close()
		require.Error(t, err, "status=%d", status)
		require.True(t, sawRedirectsDisabled, "status=%d", status)
		require.Equal(t, 1, primaryHits, "status=%d", status)
		require.Equal(t, 0, targetHits, "redirect target must not be hit status=%d", status)
		require.Equal(t, http.StatusBadGateway, rec.Code, "status=%d", status)
		require.True(t, IsResponseCommitted(c), "status=%d", status)
		require.False(t, errors.As(err, &failoverErr), "status=%d", status)
	}

	// Native Anthropic returning stop_reason=max_tokens (or missing compaction checkpoint) on explicit compact MUST fail closed 502
	antMaxTokensSSE := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_inc","type":"message","role":"assistant","model":"claude-sonnet-4-6","content":[],"stop_reason":null,"usage":{"input_tokens":5,"output_tokens":0}}}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial summary"}}`,
		``,
		`event: content_block_stop`,
		`data: {"type":"content_block_stop","index":0}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":3}}`,
		``,
		`event: message_stop`,
		`data: {"type":"message_stop"}`,
		``,
	}, "\n")
	upAntInc := &httpUpstreamRecorder{responses: []*http.Response{
		{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(antMaxTokensSSE))},
	}}
	svcAntInc := &OpenAIGatewayService{
		cfg:          &config.Config{Security: config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{Enabled: false, AllowInsecureHTTP: true}}},
		httpUpstream: upAntInc,
	}
	acctAntInc := &Account{
		ID: 291, Name: "ant-compact-max-tokens", Platform: PlatformKimi, Type: AccountTypeAPIKey,
		Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
		Credentials: map[string]any{"api_key": "sk-ant", "api_protocol": APIProtocolAnthropic, "base_url": "http://anthropic.example"},
	}
	recAntInc := httptest.NewRecorder()
	cAntInc, _ := gin.CreateTestContext(recAntInc)
	reqAntInc := []byte(`{"model":"gpt-5.4","stream":true,"input":[{"role":"user","content":"compact me"}]}`)
	cAntInc.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(reqAntInc))
	_, errAntInc := svcAntInc.Forward(ctx, cAntInc, acctAntInc, reqAntInc)
	require.Error(t, errAntInc)
	require.Len(t, upAntInc.requests, 1)
	require.Equal(t, http.StatusBadGateway, recAntInc.Code)
	require.True(t, IsResponseCommitted(cAntInc))
	require.False(t, errors.As(errAntInc, &failoverErr))

	// 9c. Negotiated second-hop SSE event: response.completed with inner status=incomplete MUST fail closed 502 even with valid compaction item
	for _, ptMode := range []bool{false, true} {
		contradictorySSE := "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_neg_inc\",\"status\":\"incomplete\",\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\"gAAAAABvalidcheckpointxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\"}],\"usage\":{\"input_tokens\":10,\"output_tokens\":2}}}\n\n"
		upNegInc := &httpUpstreamRecorder{responses: []*http.Response{
			{StatusCode: http.StatusNotFound, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"route_not_found"}}`))},
			{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(contradictorySSE))},
		}}
		svcNegInc := openAIClientToolsTestService(upNegInc)
		acctNegInc := &Account{
			ID: 292, Name: "neg-contradictory-status", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
			Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
			Credentials: map[string]any{"api_key": "sk-test"},
			Extra:       map[string]any{"openai_passthrough": ptMode},
		}
		recNegInc := httptest.NewRecorder()
		cNegInc, _ := gin.CreateTestContext(recNegInc)
		reqNegInc := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
		cNegInc.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(reqNegInc))
		_, errNegInc := svcNegInc.Forward(ctx, cNegInc, acctNegInc, reqNegInc)
		require.Error(t, errNegInc, "pt=%v", ptMode)
		require.Len(t, upNegInc.requests, 2, "pt=%v", ptMode)
		require.Equal(t, http.StatusBadGateway, recNegInc.Code, "pt=%v", ptMode)
		require.True(t, IsResponseCommitted(cNegInc), "pt=%v", ptMode)
		require.NotContains(t, recNegInc.Body.String(), "gAAAAABvalidcheckpointxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
		require.False(t, errors.As(errNegInc, &failoverErr), "pt=%v", ptMode)
	}

	// 9d. First-hop JSON status=queued AND empty 200 body MUST fail closed 502 in both Forward and Passthrough
	for _, ptMode := range []bool{false, true} {
		for _, rawBody := range []string{
			`{"id":"resp_q","status":"queued","usage":{"input_tokens":5,"output_tokens":0}}`,
			``,
			`{}`,
		} {
			upQ := &httpUpstreamRecorder{responses: []*http.Response{
				{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(rawBody))},
			}}
			svcQ := openAIClientToolsTestService(upQ)
			acctQ := &Account{
				ID: 293, Name: "first-hop-queued-or-empty", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
				Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
				Credentials: map[string]any{"api_key": "sk-test"},
				Extra:       map[string]any{"openai_passthrough": ptMode},
			}
			recQ := httptest.NewRecorder()
			cQ, _ := gin.CreateTestContext(recQ)
			reqQ := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
			cQ.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(reqQ))
			_, errQ := svcQ.Forward(ctx, cQ, acctQ, reqQ)
			require.Error(t, errQ, "pt=%v body=%q", ptMode, rawBody)
			require.Len(t, upQ.requests, 1)
			require.Equal(t, http.StatusBadGateway, recQ.Code, "pt=%v body=%q", ptMode, rawBody)
			require.True(t, IsResponseCommitted(cQ), "pt=%v body=%q", ptMode, rawBody)
			require.False(t, errors.As(errQ, &failoverErr), "pt=%v body=%q", ptMode, rawBody)
		}
	}

	// 9e-2. DeepSeek compact via raw Chat Completions finish_reason=length MUST NOT synthesize status=completed
	dsLenJSON := `{"id":"chatcmpl_len","object":"chat.completion","created":1700000000,"model":"deepseek-chat","choices":[{"index":0,"message":{"role":"assistant","content":"truncated summary"},"finish_reason":"length"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`
	upDSLen := &httpUpstreamRecorder{responses: []*http.Response{
		{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(dsLenJSON))},
	}}
	svcDSLen := openAIClientToolsTestService(upDSLen)
	acctDSLen := &Account{
		ID: 295, Name: "ds-length-compact", Platform: PlatformDeepseek, Type: AccountTypeAPIKey,
		Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
		Credentials: map[string]any{"api_key": "ds-test", "api_protocol": APIProtocolChatCompletions, "base_url": "https://deepseek.example.test/v1"},
	}
	recDSLen := httptest.NewRecorder()
	cDSLen, _ := gin.CreateTestContext(recDSLen)
	MarkOpenAINativeCompactionV2(cDSLen)
	reqDSLen := []byte(`{"model":"deepseek-chat","stream":true,"input":[{"type":"message","role":"user","content":"hi"},{"type":"compaction_trigger"}]}`)
	cDSLen.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqDSLen))
	_, errDSLen := svcDSLen.Forward(ctx, cDSLen, acctDSLen, reqDSLen)
	require.Error(t, errDSLen)
	require.Len(t, upDSLen.requests, 1)
	require.Equal(t, http.StatusBadGateway, recDSLen.Code)
	require.True(t, IsResponseCommitted(cDSLen))
	require.NotContains(t, recDSLen.Body.String(), `"type":"compaction"`)

	// 9f. WS HTTP bridge explicit compact receiving 307 MUST emit WS error with status=502 (not 307), 1 hit, no retry/failover
	upBr307 := &httpUpstreamRecorder{responses: []*http.Response{
		{
			StatusCode: http.StatusTemporaryRedirect,
			Header:     http.Header{"Location": []string{"https://redirect.example.test/v1/responses"}},
			Body:       io.NopCloser(strings.NewReader("")),
		},
	}}
	svcBr307 := openAIClientToolsTestService(upBr307)
	acctBr307 := &Account{
		ID: 296, Name: "bridge-compact-307", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
		Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
		Credentials: map[string]any{"api_key": "sk-test"},
	}
	recBr307 := httptest.NewRecorder()
	cBr307, _ := gin.CreateTestContext(recBr307)
	cBr307.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
	var writtenBrEvents [][]byte
	brCompactPayload := []byte(`{"type":"response.create","model":"gpt-5.4","store":false,"input":[{"role":"user","content":"compact me"},{"type":"compaction_trigger"}]}`)
	_, errBr307 := svcBr307.proxyOpenAIWSHTTPBridgeTurn(ctx, cBr307, acctBr307, "sk-test", brCompactPayload, len(brCompactPayload), "gpt-5.4", "", "", "", "", 1, func(ev []byte) error {
		writtenBrEvents = append(writtenBrEvents, append([]byte(nil), ev...))
		return nil
	})
	require.Error(t, errBr307)
	require.Len(t, upBr307.requests, 1)
	require.True(t, HTTPUpstreamRedirectsDisabled(upBr307.requests[0].Context()))
	require.Len(t, writtenBrEvents, 1)
	require.Equal(t, int64(http.StatusBadGateway), gjson.GetBytes(writtenBrEvents[0], "status").Int())

	// 9g. Transport-layer /backend-api/codex/compact disables redirects on bare context, and valid 200 usage JSON succeeds
	upCodexCompact := v17HTTPUpstreamFunc(func(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
		require.True(t, HTTPUpstreamRedirectsDisabled(req.Context()), "path=%s must disable redirects", req.URL.Path)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"usage":{"input_tokens":1,"output_tokens":2}}`)),
		}, nil
	})
	svc2cRelayCompact := openAIClientToolsTestService(nil)
	svc2cRelayCompact.httpUpstream = upCodexCompact
	acctCodexCompact := &Account{
		ID: 297, Name: "codex-compact-transport", Platform: PlatformOpenAI, Type: AccountTypeOAuth,
		Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
		Credentials: map[string]any{"access_token": "oauth-token", "chatgpt_account_id": "chatgpt-acc"},
	}
	bareCodexReq := httptest.NewRequest(http.MethodPost, "https://chatgpt.com/backend-api/codex/compact", strings.NewReader(`{"model":"gpt-5.4","input":"hi"}`))
	codexResp, codexErr := svc2cRelayCompact.doOpenAIUpstream(bareCodexReq, "", acctCodexCompact)
	require.NoError(t, codexErr)
	_ = codexResp.Body.Close()

	rec2cRelayFwd := httptest.NewRecorder()
	c2cRelayFwd, _ := gin.CreateTestContext(rec2cRelayFwd)
	codexFwdBody := []byte(`{"model":"gpt-5.4","input":"hi"}`)
	c2cRelayFwd.Request = httptest.NewRequest(http.MethodPost, "/openai/v1/responses/compact", bytes.NewReader(codexFwdBody))
	resCodexFwd, errCodexFwd := svc2cRelayCompact.Forward(ctx, c2cRelayFwd, acctCodexCompact, codexFwdBody)
	require.NoError(t, errCodexFwd)
	require.NotNil(t, resCodexFwd)

	// 9h. Passthrough !usageParsed non-SSE 200 JSON without checkpoint fails closed 502 without failover
	upPassNoCmp := &httpUpstreamRecorder{responses: []*http.Response{
		{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"id":"resp_no_usage_no_cmp","status":"completed"}`))},
	}}
	svcPassNoCmp := openAIClientToolsTestService(upPassNoCmp)
	acctPassNoCmp := &Account{
		ID: 298, Name: "pass-no-checkpoint", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
		Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
		Credentials: map[string]any{"api_key": "sk-test"},
		Extra:       map[string]any{"openai_passthrough": true},
	}
	recPassNoCmp := httptest.NewRecorder()
	cPassNoCmp, _ := gin.CreateTestContext(recPassNoCmp)
	reqPassNoCmp := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
	cPassNoCmp.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(reqPassNoCmp))
	_, errPassNoCmp := svcPassNoCmp.Forward(ctx, cPassNoCmp, acctPassNoCmp, reqPassNoCmp)
	require.Error(t, errPassNoCmp)
	require.Len(t, upPassNoCmp.requests, 1)
	require.Equal(t, http.StatusBadGateway, recPassNoCmp.Code)
	require.True(t, IsResponseCommitted(cPassNoCmp))
	require.False(t, errors.As(errPassNoCmp, &failoverErr))

	// 9i. Native Anthropic explicit compact EOF without message_stop (finalResp == nil) fails closed in both JSON and committed-keepalive SSE modes
	antOnlyStartSSE := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_only\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-4-6\",\"content\":[],\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n"
	for _, keepaliveStream := range []bool{false, true} {
		upAntEOF := &httpUpstreamRecorder{responses: []*http.Response{
			{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(antOnlyStartSSE))},
		}}
		svcAntEOF := &OpenAIGatewayService{
			cfg:          &config.Config{Security: config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{Enabled: false, AllowInsecureHTTP: true}}},
			httpUpstream: upAntEOF,
		}
		recAntEOF := httptest.NewRecorder()
		cAntEOF, _ := gin.CreateTestContext(recAntEOF)
		reqAntEOF := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
		cAntEOF.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(reqAntEOF))
		var stopKA func()
		if keepaliveStream {
			MarkOpenAICompactClientStream(cAntEOF)
			stopKA = StartOpenAICompactSSEKeepalive(cAntEOF, time.Millisecond)
			time.Sleep(25 * time.Millisecond)
		}
		_, errAntEOF := svcAntEOF.Forward(ctx, cAntEOF, acctAntInc, reqAntEOF)
		if stopKA != nil {
			stopKA()
		}
		require.Error(t, errAntEOF, "keepalive=%v", keepaliveStream)
		require.Len(t, upAntEOF.requests, 1)
		require.True(t, IsResponseCommitted(cAntEOF), "keepalive=%v", keepaliveStream)
		require.False(t, errors.As(errAntEOF, &failoverErr))
		if keepaliveStream {
			require.Contains(t, recAntEOF.Body.String(), "response.failed")
			require.NotContains(t, recAntEOF.Body.String(), "response.completed")
		} else {
			require.Equal(t, http.StatusBadGateway, recAntEOF.Code)
		}
	}

	// 9j. Streaming compact empty/incomplete terminals MUST suppress downstream frame + fail without failover; WS bridge & raw-CC explicit compact 502 MUST NOT failover
	for _, ptMode := range []bool{false, true} {
		for _, sseBody := range []string{
			"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{}}\n\n",
			"event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"resp_st_inc\",\"status\":\"incomplete\"}}\n\n",
		} {
			upStEmpty := &httpUpstreamRecorder{responses: []*http.Response{
				{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(sseBody))},
			}}
			svcStEmpty := openAIClientToolsTestService(upStEmpty)
			acctStEmpty := &Account{
				ID: 299, Name: "stream-compact-empty-or-incomplete", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
				Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
				Credentials: map[string]any{"api_key": "sk-test"},
				Extra:       map[string]any{"openai_passthrough": ptMode},
			}
			recStEmpty := httptest.NewRecorder()
			cStEmpty, _ := gin.CreateTestContext(recStEmpty)
			MarkOpenAINativeCompactionV2(cStEmpty)
			reqStEmpty := []byte(`{"model":"gpt-5.4","stream":true,"input":[{"role":"user","content":"compact me"},{"type":"compaction_trigger"}]}`)
			cStEmpty.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqStEmpty))
			_, errStEmpty := svcStEmpty.Forward(ctx, cStEmpty, acctStEmpty, reqStEmpty)
			require.Error(t, errStEmpty, "pt=%v sse=%s", ptMode, sseBody)
			require.Len(t, upStEmpty.requests, 1, "pt=%v sse=%s", ptMode, sseBody)
			require.False(t, errors.As(errStEmpty, &failoverErr), "pt=%v sse=%s", ptMode, sseBody)
			require.NotContains(t, recStEmpty.Body.String(), "response.completed", "pt=%v sse=%s", ptMode, sseBody)
			require.NotContains(t, recStEmpty.Body.String(), "response.incomplete", "pt=%v sse=%s", ptMode, sseBody)
		}
	}

	upBr502 := &httpUpstreamRecorder{responses: []*http.Response{
		{
			StatusCode: http.StatusBadGateway,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"bad gateway"}}`)),
		},
	}}
	svcBr502 := openAIClientToolsTestService(upBr502)
	recBr502 := httptest.NewRecorder()
	cBr502, _ := gin.CreateTestContext(recBr502)
	cBr502.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", nil)
	brNoTriggerPayload := []byte(`{"type":"response.create","model":"gpt-5.4","store":false,"input":[{"role":"user","content":"compact me"}]}`)
	_, errBr502 := svcBr502.proxyOpenAIWSHTTPBridgeTurn(ctx, cBr502, acctBr307, "sk-test", brNoTriggerPayload, len(brNoTriggerPayload), "gpt-5.4", "", "", "", "", 1, func(ev []byte) error {
		return nil
	})
	require.Error(t, errBr502)
	require.Len(t, upBr502.requests, 1)
	require.False(t, errors.As(errBr502, &failoverErr))

	upDS502 := &httpUpstreamRecorder{responses: []*http.Response{
		{
			StatusCode: http.StatusBadGateway,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"bad gateway"}}`)),
		},
	}}
	svcDS502 := openAIClientToolsTestService(upDS502)
	recDS502 := httptest.NewRecorder()
	cDS502, _ := gin.CreateTestContext(recDS502)
	reqDS502 := []byte(`{"model":"deepseek-chat","stream":false,"input":"compact me"}`)
	cDS502.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(reqDS502))
	_, errDS502 := svcDS502.forwardResponsesViaRawChatCompletions(ctx, cDS502, acctDSLen, reqDS502, time.Now())
	require.Error(t, errDS502)
	require.Len(t, upDS502.requests, 1)
	require.Equal(t, http.StatusBadGateway, recDS502.Code)
	require.False(t, errors.As(errDS502, &failoverErr))
}

func TestV17_15GatekeeperRegressions(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()
	var failoverErr *UpstreamFailoverError
	const cipher = "gAAAAABv1715checkpointxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"

	frame := func(eventType, data string) string {
		return "event: " + eventType + "\ndata: " + data + "\n\n"
	}
	addedValid := `{"type":"response.output_item.added","output_index":0,"item":{"id":"cmp_1","type":"compaction","encrypted_content":"` + cipher + `"}}`
	addedPending := `{"type":"response.output_item.added","output_index":0,"item":{"id":"cmp_1","type":"compaction","status":"in_progress"}}`
	doneValid := `{"type":"response.output_item.done","output_index":0,"item":{"id":"cmp_1","type":"compaction","status":"completed","encrypted_content":"` + cipher + `"}}`
	doneIncomplete := `{"type":"response.output_item.done","output_index":0,"item":{"id":"cmp_1","type":"compaction","status":"incomplete"}}`
	doneSummaryOnly := `{"type":"response.output_item.done","output_index":0,"item":{"id":"cmp_1","type":"compaction","status":"completed","summary":"history"}}`
	completedUsage := `{"type":"response.completed","response":{"id":"resp_1715","status":"completed","output":[],"usage":{"input_tokens":4,"output_tokens":2}}}`
	completedBare := `{"type":"response.completed","response":{"id":"resp_1715","status":"completed","output":[]}}`

	// 10a. Stream evidence: only a structurally valid ciphertext on the item's
	// final form is a checkpoint, and error envelopes are never success evidence.
	type streamEvent struct {
		eventType string
		data      string
		output    bool
	}
	for _, tc := range []struct {
		name           string
		events         []streamEvent
		terminal       string
		wantNegotiated bool
		wantExplicit   bool
	}{
		{
			name:         "summary only is not a checkpoint",
			events:       []streamEvent{{"response.output_item.done", doneSummaryOnly, false}},
			terminal:     completedUsage,
			wantExplicit: true,
		},
		{
			name: "added checkpoint later marked incomplete",
			events: []streamEvent{
				{"response.output_item.added", addedValid, false},
				{"response.output_item.done", doneIncomplete, false},
			},
			terminal: completedUsage,
		},
		{
			name: "done without ciphertext replaces the added checkpoint",
			events: []streamEvent{
				{"response.output_item.added", addedValid, false},
				{"response.output_item.done", doneSummaryOnly, false},
			},
			terminal:     completedUsage,
			wantExplicit: true,
		},
		{
			name: "done matched by output_index",
			events: []streamEvent{
				{"response.output_item.added", `{"type":"response.output_item.added","output_index":0,"item":{"type":"compaction","encrypted_content":"` + cipher + `"}}`, false},
				{"response.output_item.done", `{"type":"response.output_item.done","output_index":0,"item":{"id":"cmp_late","type":"compaction","status":"failed"}}`, false},
			},
			terminal: completedUsage,
		},
		{
			name: "unkeyed done replaces the pending added",
			events: []streamEvent{
				{"response.output_item.added", `{"type":"response.output_item.added","item":{"id":"cmp_1","type":"compaction","encrypted_content":"` + cipher + `"}}`, false},
				{"response.output_item.done", `{"type":"response.output_item.done","item":{"type":"compaction","status":"incomplete"}}`, false},
			},
			terminal: completedUsage,
		},
		{
			name:         "structurally invalid ciphertext",
			events:       []streamEvent{{"response.output_item.done", `{"type":"response.output_item.done","item":{"id":"cmp_1","type":"compaction","status":"completed","encrypted_content":"blob"}}`, false}},
			terminal:     completedBare,
			wantExplicit: true,
		},
		{
			name: "pending added then completed done",
			events: []streamEvent{
				{"response.output_item.added", addedPending, false},
				{"response.output_item.done", doneValid, false},
			},
			terminal:       completedBare,
			wantNegotiated: true,
			wantExplicit:   true,
		},
		{
			name: "late added never overrides done",
			events: []streamEvent{
				{"response.output_item.done", doneValid, false},
				{"response.output_item.added", addedPending, false},
			},
			terminal:       completedBare,
			wantNegotiated: true,
			wantExplicit:   true,
		},
		{
			name:           "terminal checkpoint",
			terminal:       `{"type":"response.completed","response":{"status":"completed","output":[{"type":"compaction","encrypted_content":"` + cipher + `"}]}}`,
			wantNegotiated: true,
			wantExplicit:   true,
		},
		{
			name:     "terminal error envelope",
			events:   []streamEvent{{"response.output_item.done", doneValid, false}},
			terminal: `{"type":"response.completed","response":{"status":"completed","error":{"message":"boom"},"output":[]}}`,
		},
		{
			name:           "null error member is not an envelope",
			events:         []streamEvent{{"response.output_item.done", doneValid, false}},
			terminal:       `{"type":"response.completed","response":{"status":"completed","error":null,"output":[]}}`,
			wantNegotiated: true,
			wantExplicit:   true,
		},
		{
			name:     "error usage is not success evidence",
			events:   []streamEvent{{"error", `{"type":"error","error":{"message":"boom","usage":{"input_tokens":9,"output_tokens":5}}}`, true}},
			terminal: completedBare,
		},
		{
			name: "stray error envelope poisons the turn",
			events: []streamEvent{
				{"", `{"error":{"message":"boom","usage":{"input_tokens":9,"output_tokens":5}}}`, true},
				{"response.output_item.done", doneValid, false},
			},
			terminal: completedUsage,
		},
		{
			name:         "non-error usage counts only without negotiation",
			events:       []streamEvent{{"response.in_progress", `{"type":"response.in_progress","response":{"usage":{"input_tokens":9,"output_tokens":0}}}`, false}},
			terminal:     completedBare,
			wantExplicit: true,
		},
		{
			name:     "invalid terminal payload",
			events:   []streamEvent{{"response.output_item.done", doneValid, false}},
			terminal: `not-json`,
		},
	} {
		for _, negotiated := range []bool{true, false} {
			evidence := &openAICompactStreamEvidence{}
			for _, event := range tc.events {
				evidence.observe(event.eventType, []byte(event.data), event.output)
			}
			evidence.observe("response.completed", []byte(tc.terminal), false)
			want := tc.wantExplicit
			if negotiated {
				want = tc.wantNegotiated
			}
			require.Equal(t, want, evidence.completedTerminalOK([]byte(tc.terminal), false, negotiated), "case=%s negotiated=%v", tc.name, negotiated)
		}
	}

	// 10b. An HTTP 200 error envelope is never a compact success, with or without usage.
	for _, tc := range []struct {
		body              string
		requireCheckpoint bool
		wantErr           bool
	}{
		{`{"error":{"message":"boom","usage":{"input_tokens":7,"output_tokens":3}}}`, false, true},
		{`{"error":{"usage":{"input_tokens":7,"output_tokens":3}}}`, false, true},
		{`{"data":{"error":{"message":"boom","usage":{"input_tokens":7,"output_tokens":3}}}}`, false, true},
		{`{"type":"error","id":"resp_err","usage":{"input_tokens":7,"output_tokens":3}}`, false, true},
		{`{"id":"resp_err","status":"completed","error":{"code":"server_error"},"output":[{"type":"compaction","encrypted_content":"` + cipher + `"}]}`, true, true},
		{`{"id":"resp_ok","status":"completed","error":null,"usage":{"input_tokens":1,"output_tokens":2}}`, false, false},
		{`{"usage":{"input_tokens":1,"output_tokens":2}}`, false, false},
		{`{"id":"resp_ok","error":{"code":null,"message":""},"output":[{"type":"compaction","encrypted_content":"` + cipher + `"}]}`, true, false},
	} {
		err := validateExplicitOpenAICompactJSONBody([]byte(tc.body), tc.requireCheckpoint)
		if tc.wantErr {
			require.Error(t, err, "body=%s", tc.body)
		} else {
			require.NoError(t, err, "body=%s", tc.body)
		}
	}

	newAccount := func(id int64, ptMode bool) *Account {
		return &Account{
			ID: id, Name: "v17-15-gatekeeper", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
			Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
			Credentials: map[string]any{"api_key": "sk-test"},
			Extra:       map[string]any{"openai_passthrough": ptMode},
		}
	}
	jsonResponse := func(status int, body string) *http.Response {
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}
	}
	sseResponse := func(body string) *http.Response {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(body))}
	}
	compactRequest := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)

	for _, ptMode := range []bool{false, true} {
		// 10c. A completed JSON checkpoint without usage is a valid compact response.
		upNoUsage := &httpUpstreamRecorder{responses: []*http.Response{
			jsonResponse(http.StatusOK, `{"id":"resp_cmp_no_usage","object":"response.compaction","status":"completed","output":[{"type":"compaction","encrypted_content":"`+cipher+`"}]}`),
		}}
		recNoUsage := httptest.NewRecorder()
		cNoUsage, _ := gin.CreateTestContext(recNoUsage)
		cNoUsage.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(compactRequest))
		resNoUsage, errNoUsage := openAIClientToolsTestService(upNoUsage).Forward(ctx, cNoUsage, newAccount(300, ptMode), compactRequest)
		require.NoError(t, errNoUsage, "pt=%v", ptMode)
		require.NotNil(t, resNoUsage, "pt=%v", ptMode)
		require.Len(t, upNoUsage.requests, 1, "pt=%v", ptMode)
		require.Equal(t, http.StatusOK, recNoUsage.Code, "pt=%v", ptMode)
		require.Equal(t, cipher, gjson.GetBytes(recNoUsage.Body.Bytes(), "output.0.encrypted_content").String(), "pt=%v", ptMode)

		// 10d. An HTTP 200 error envelope carrying usage fails closed without failover.
		for _, rawBody := range []string{
			`{"error":{"message":"upstream exploded","usage":{"input_tokens":7,"output_tokens":3}}}`,
			`{"error":{"usage":{"input_tokens":7,"output_tokens":3}}}`,
			`{"data":{"error":{"message":"upstream exploded","usage":{"input_tokens":7,"output_tokens":3}}}}`,
		} {
			upErrUsage := &httpUpstreamRecorder{responses: []*http.Response{jsonResponse(http.StatusOK, rawBody)}}
			recErrUsage := httptest.NewRecorder()
			cErrUsage, _ := gin.CreateTestContext(recErrUsage)
			cErrUsage.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(compactRequest))
			_, errErrUsage := openAIClientToolsTestService(upErrUsage).Forward(ctx, cErrUsage, newAccount(301, ptMode), compactRequest)
			require.Error(t, errErrUsage, "pt=%v body=%s", ptMode, rawBody)
			require.Len(t, upErrUsage.requests, 1, "pt=%v body=%s", ptMode, rawBody)
			require.Equal(t, http.StatusBadGateway, recErrUsage.Code, "pt=%v body=%s", ptMode, rawBody)
			require.True(t, IsResponseCommitted(cErrUsage), "pt=%v body=%s", ptMode, rawBody)
			require.False(t, errors.As(errErrUsage, &failoverErr), "pt=%v body=%s", ptMode, rawBody)
		}

		// 10e. Streaming explicit compact: an item marked incomplete by its done
		// event suppresses the completed terminal; a completed checkpoint passes.
		streamRequest := []byte(`{"model":"gpt-5.4","stream":true,"input":[{"role":"user","content":"compact me"},{"type":"compaction_trigger"}]}`)
		for _, tc := range []struct {
			name    string
			body    string
			wantErr bool
		}{
			{
				name:    "added checkpoint later marked incomplete",
				body:    frame("response.output_item.added", addedValid) + frame("response.output_item.done", doneIncomplete) + frame("response.completed", completedUsage),
				wantErr: true,
			},
			{
				name: "completed checkpoint",
				body: frame("response.output_item.added", addedPending) + frame("response.output_item.done", doneValid) + frame("response.completed", completedUsage),
			},
		} {
			upStream := &httpUpstreamRecorder{responses: []*http.Response{sseResponse(tc.body)}}
			recStream := httptest.NewRecorder()
			cStream, _ := gin.CreateTestContext(recStream)
			MarkOpenAINativeCompactionV2(cStream)
			cStream.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(streamRequest))
			_, errStream := openAIClientToolsTestService(upStream).Forward(ctx, cStream, newAccount(302, ptMode), streamRequest)
			require.Len(t, upStream.requests, 1, "case=%s pt=%v", tc.name, ptMode)
			if tc.wantErr {
				require.Error(t, errStream, "case=%s pt=%v", tc.name, ptMode)
				require.False(t, errors.As(errStream, &failoverErr), "case=%s pt=%v", tc.name, ptMode)
				require.NotContains(t, recStream.Body.String(), "response.completed", "case=%s pt=%v", tc.name, ptMode)
			} else {
				require.NoError(t, errStream, "case=%s pt=%v", tc.name, ptMode)
				require.Contains(t, recStream.Body.String(), "response.completed", "case=%s pt=%v", tc.name, ptMode)
				require.Contains(t, recStream.Body.String(), cipher, "case=%s pt=%v", tc.name, ptMode)
			}
		}

		// 10f. Negotiated second hop: the completed terminal needs a structurally
		// valid checkpoint on the item's final form.
		for _, wantStream := range []bool{false, true} {
			for _, tc := range []struct {
				name    string
				body    string
				wantErr bool
			}{
				{
					name:    "added checkpoint later marked incomplete",
					body:    frame("response.output_item.added", addedValid) + frame("response.output_item.done", doneIncomplete) + frame("response.completed", completedUsage),
					wantErr: true,
				},
				{
					name:    "summary only",
					body:    frame("response.output_item.done", doneSummaryOnly) + frame("response.completed", completedUsage),
					wantErr: true,
				},
				{
					name: "completed checkpoint",
					body: frame("response.output_item.added", addedPending) + frame("response.output_item.done", doneValid) + frame("response.completed", completedUsage),
				},
			} {
				upNeg := &httpUpstreamRecorder{responses: []*http.Response{
					jsonResponse(http.StatusNotFound, `{"error":{"code":"route_not_found"}}`),
					sseResponse(tc.body),
				}}
				recNeg := httptest.NewRecorder()
				cNeg, _ := gin.CreateTestContext(recNeg)
				if wantStream {
					MarkOpenAICompactNegotiationClientStream(cNeg)
				}
				cNeg.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(compactRequest))
				_, errNeg := openAIClientToolsTestService(upNeg).Forward(ctx, cNeg, newAccount(303, ptMode), compactRequest)
				require.Len(t, upNeg.requests, 2, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
				require.True(t, IsOpenAICompactRouteNegotiated(cNeg), "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
				if tc.wantErr {
					require.Error(t, errNeg, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.False(t, errors.As(errNeg, &failoverErr), "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.NotContains(t, recNeg.Body.String(), "response.completed", "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.NotContains(t, recNeg.Body.String(), "response.compaction", "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
				} else {
					require.NoError(t, errNeg, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.Equal(t, http.StatusOK, recNeg.Code, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.Contains(t, recNeg.Body.String(), cipher, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
				}
			}
		}
	}
}

func TestV17_16GatekeeperRegressions(t *testing.T) {
	gin.SetMode(gin.TestMode)
	defer setOpenAICompactionPlanAGroupsForTest("32,37")()
	ctx := context.Background()
	var failoverErr *UpstreamFailoverError
	cipher := "gAAAAABv1716" + strings.Repeat("c", 96)

	frame := func(eventName, data string) string {
		return "event: " + eventName + "\ndata: " + data + "\n\n"
	}
	validDone := `{"type":"response.output_item.done","output_index":0,"item":{"id":"cmp_ok","type":"compaction","status":"completed","encrypted_content":"` + cipher + `"}}`
	incompleteDone := `{"type":"response.output_item.done","output_index":0,"item":{"id":"cmp_bad","type":"compaction","status":"incomplete"}}`
	summaryDone := `{"type":"response.output_item.done","output_index":0,"item":{"id":"cmp_sum","type":"compaction","status":"completed","summary":"history"}}`
	completedEmpty := `{"type":"response.completed","response":{"id":"resp_1716","status":"completed","output":[],"usage":{"input_tokens":4,"output_tokens":2}}}`
	completedCheckpoint := `{"type":"response.completed","response":{"id":"resp_1716","status":"completed","output":[{"type":"compaction","encrypted_content":"` + cipher + `"}],"usage":{"input_tokens":4,"output_tokens":2}}}`
	outerErrorCheckpoint := `{"type":"response.completed","error":{"message":"boom"},"response":{"id":"resp_1716","status":"completed","output":[{"type":"compaction","encrypted_content":"` + cipher + `"}],"usage":{"input_tokens":4,"output_tokens":2}}}`
	deltaPayload := `{"type":"response.output_text.delta","delta":"x"}`
	splitDone := "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0,\ndata: \"item\":{\"id\":\"cmp_ok\",\"type\":\"compaction\",\"status\":\"completed\",\"encrypted_content\":\"" + cipher + "\"}}\n\n"
	splitCompleted := "event: response.completed\ndata: {\"type\":\"response.completed\",\ndata: \"response\":{\"id\":\"resp_1716\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":4,\"output_tokens\":2}}}\n\n"

	// 11a. A native checkpoint shorter than the shortest Fernet token is not a checkpoint.
	require.False(t, isStructurallyValidCompactionEncryptedContent("gAAAAAB"+strings.Repeat("t", 90)))
	require.True(t, isStructurallyValidCompactionEncryptedContent("gAAAAAB"+strings.Repeat("t", 91)))
	require.False(t, isStructurallyValidCompactionEncryptedContent("gAAAAAB"+strings.Repeat("t", 89)+"=="))
	cTrunc := newOpenAICompactFallbackTestContext(t, "/v1/responses/compact")
	cTrunc.Set(compactRouteNegotiatedKey, true)
	_, errTrunc := finishNegotiatedOpenAICompact(cTrunc, "response.completed", []byte(`{"id":"resp_trunc","status":"completed","output":[{"type":"compaction","encrypted_content":"gAAAAAB`+strings.Repeat("t", 30)+`"}]}`))
	require.Error(t, errTrunc)

	// 11b. One payload per event: a payload split across data lines is reassembled,
	// an unfinished one is reported, and the stream terminator is left alone.
	var joiner openAICompactSSEDataJoiner
	payload, wait := joiner.push(`{"type":"response.completed",`)
	require.True(t, wait)
	require.Empty(t, payload)
	payload, wait = joiner.push(`"response":{"status":"completed"}}`)
	require.False(t, wait)
	require.True(t, gjson.Valid(payload))
	require.NotContains(t, payload, "\n")
	require.Equal(t, "completed", gjson.Get(payload, "response.status").String())
	require.False(t, joiner.endEvent())
	_, wait = joiner.push(`{"type":"response.completed",`)
	require.True(t, wait)
	require.True(t, joiner.endEvent())
	payload, wait = joiner.push("[DONE]")
	require.False(t, wait)
	require.Equal(t, "[DONE]", payload)
	require.True(t, joiner.dataSeen())
	require.False(t, joiner.endEvent())
	require.False(t, joiner.dataSeen())
	var flood openAICompactSSEDataJoiner
	_, wait = flood.push(`{"k":[`)
	require.True(t, wait)
	for i := 0; i < openAICompactSSEJoinMaxLines; i++ {
		_, wait = flood.push(`1,`)
		require.True(t, wait)
	}
	_, wait = flood.push(`1]}`)
	require.True(t, wait, "a payload split across too many lines is never released")
	require.True(t, flood.endEvent())

	// 11c. An event name and a payload type that disagree about completion cannot be validated as one event.
	for _, tc := range []struct {
		name string
		data string
		want bool
	}{
		{"response.completed", deltaPayload, true},
		{"response.completed", `{"type":"response.completed","response":{}}`, false},
		{"response.completed", `{"type":"response.done","response":{}}`, false},
		{"response.completed", `{"response":{}}`, false},
		{"response.incomplete", `{"type":"response.completed","response":{}}`, true},
		{"response.failed", `{"type":"response.completed","response":{}}`, true},
		{"error", `{"type":"invalid_request_error","message":"x"}`, false},
		{"message", `{"type":"response.completed","response":{}}`, false},
		{"", `{"type":"response.completed","response":{}}`, false},
	} {
		require.Equal(t, tc.want, openAICompactSSEEventNameConflict(tc.name, []byte(tc.data)), "name=%q data=%s", tc.name, tc.data)
	}

	// 11d. Stream evidence: one item can neither erase another item's failed done
	// form nor hide another item's checkpoint, and ambiguous JSON is never evidence.
	for _, tc := range []struct {
		name           string
		events         []string
		terminal       string
		wantNegotiated bool
		wantExplicit   bool
	}{
		{
			name:     "a different item cannot erase a failed done",
			events:   []string{incompleteDone, validDone},
			terminal: completedEmpty,
		},
		{
			name:           "a different item cannot hide a checkpoint",
			events:         []string{validDone, summaryDone},
			terminal:       completedEmpty,
			wantNegotiated: true,
			wantExplicit:   true,
		},
		{
			name:     "duplicate members in an item event",
			events:   []string{`{"type":"response.output_item.done","output_index":0,"item":{"id":"cmp_dup","type":"compaction","status":"completed","status":"incomplete","encrypted_content":"` + cipher + `"}}`},
			terminal: completedEmpty,
		},
		{
			name:     "duplicate members in the terminal",
			events:   []string{validDone},
			terminal: `{"type":"response.completed","response":{"status":"completed","output":[]},"response":{"status":"incomplete"}}`,
		},
		{
			name:     "terminal without a response object",
			events:   []string{validDone},
			terminal: `{"type":"response.completed","usage":{"input_tokens":4,"output_tokens":2}}`,
		},
		{
			name:     "zero usage is not evidence",
			terminal: `{"type":"response.completed","response":{"status":"completed","output":[],"usage":{"input_tokens":0,"output_tokens":0}}}`,
		},
	} {
		for _, negotiated := range []bool{true, false} {
			evidence := &openAICompactStreamEvidence{}
			for _, event := range tc.events {
				evidence.observe("response.output_item.done", []byte(event), false)
			}
			evidence.observe("response.completed", []byte(tc.terminal), false)
			want := tc.wantExplicit
			if negotiated {
				want = tc.wantNegotiated
			}
			require.Equal(t, want, evidence.completedTerminalOK([]byte(tc.terminal), false, negotiated), "case=%s negotiated=%v", tc.name, negotiated)
		}
	}

	// 11e. A buffered SSE body is judged by the same rules as a live stream.
	for _, tc := range []struct {
		name      string
		body      string
		supersede bool
		want      bool
	}{
		{"clean", frame("response.output_item.done", validDone) + frame("response.completed", completedEmpty), false, false},
		{"outer error on the completed frame", frame("response.completed", outerErrorCheckpoint), false, true},
		{"error envelope on an earlier frame", frame("response.in_progress", `{"type":"response.in_progress","response":{"error":{"message":"boom"}}}`) + frame("response.completed", completedCheckpoint), false, true},
		{"null error on an earlier frame", frame("response.in_progress", `{"type":"response.in_progress","response":{"error":null}}`) + frame("response.completed", completedCheckpoint), false, false},
		{"response.failed before completed", frame("response.failed", `{"type":"response.failed","response":{"status":"failed"}}`) + frame("response.completed", completedCheckpoint), true, true},
		{"incomplete before completed", frame("response.incomplete", `{"type":"response.incomplete","response":{"status":"incomplete"}}`) + frame("response.completed", completedCheckpoint), false, true},
		{"bare error that nothing supersedes", frame("error", `{"type":"error","error":{"message":"boom"}}`) + frame("response.completed", completedCheckpoint), false, true},
		{"bare error superseded by completion", frame("error", `{"type":"error","error":{"message":"boom"}}`) + frame("response.completed", completedCheckpoint), true, false},
		{"event name conflict", frame("response.completed", deltaPayload) + frame("response.completed", completedCheckpoint), false, true},
		{"item done incomplete", frame("response.output_item.done", incompleteDone) + frame("response.completed", completedCheckpoint), false, true},
		{"payload split across data lines", splitDone + splitCompleted, false, false},
	} {
		require.Equal(t, tc.want, openAICompactBufferedSSERejected(tc.body, tc.supersede), "case=%s", tc.name)
	}

	// 11f. Usage inside an error member, a renamed error member and duplicate
	// members never qualify an HTTP 200 body as a compact success.
	for _, body := range []string{
		`{"error":{"usage":{"input_tokens":0,"output_tokens":0}}}`,
		`{"error":{"message":"boom"},"usage":{"input_tokens":1,"output_tokens":2}}`,
		`{"id":"resp_dup","error":null,"error":{"message":"boom"}}`,
		`{"id":"resp_dup","status":"completed","status":"incomplete"}`,
		`{"usage":{"input_tokens":0,"output_tokens":0}}`,
		`{"error":{"usage":{}}}`,
		`{"id":"resp_code","error":{"code":0,"message":""}}`,
	} {
		require.Error(t, validateExplicitOpenAICompactJSONBody([]byte(body), false), "body=%s", body)
	}
	// A bare zero or false error code on an otherwise complete body is not an envelope.
	for _, body := range []string{
		`{"id":"resp_ok","error":0,"usage":{"input_tokens":1,"output_tokens":2}}`,
		`{"id":"resp_ok","error":false,"usage":{"input_tokens":1,"output_tokens":2}}`,
		`{"id":"resp_ok","error":"","usage":{"input_tokens":1,"output_tokens":2}}`,
	} {
		require.NoError(t, validateExplicitOpenAICompactJSONBody([]byte(body), false), "body=%s", body)
	}

	// 11g. A checkpoint belongs to the account at the host that minted it.
	svcHost := &OpenAIGatewayService{}
	relayOne := &Account{ID: 310, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{"base_url": "https://relay-one.example.test/v1"}}
	relayMoved := &Account{ID: 310, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{"base_url": "https://relay-two.example.test/v1"}}
	hostCipher := "opaque-relay-checkpoint-" + strings.Repeat("h", 40)
	hostEvent, _ := json.Marshal(map[string]any{"type": "response.output_item.done", "item": map[string]any{"type": "compaction", "encrypted_content": hostCipher}})
	svcHost.observeOpenAICompaction(ctx, 32, relayOne, hostEvent, "response.output_item.done")
	hostBody, _ := json.Marshal(map[string]any{"model": "gpt-5.4", "input": []any{
		map[string]any{"type": "compaction", "encrypted_content": hostCipher, "summary": "earlier work"},
		map[string]any{"type": "message", "role": "user", "content": "continue"},
	}})
	keptHost, nHost, errHost := svcHost.prepareOpenAICompactionPlanAPreflight(ctx, 32, relayOne, hostBody, openAICompactionWire{})
	require.NoError(t, errHost)
	require.Zero(t, nHost)
	require.True(t, bytes.Contains(keptHost, []byte(hostCipher)))
	movedHost, nMoved, errMoved := svcHost.prepareOpenAICompactionPlanAPreflight(ctx, 32, relayMoved, hostBody, openAICompactionWire{})
	require.NoError(t, errMoved)
	require.Equal(t, 1, nMoved)
	require.False(t, bytes.Contains(movedHost, []byte(hostCipher)))

	newAccount := func(id int64, ptMode bool) *Account {
		return &Account{
			ID: id, Name: "v17-16-gatekeeper", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
			Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{32},
			Credentials: map[string]any{"api_key": "sk-test"},
			Extra:       map[string]any{"openai_passthrough": ptMode},
		}
	}
	jsonResponse := func(status int, body string) *http.Response {
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}
	}
	sseResponse := func(body string) *http.Response {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(body))}
	}
	compactRequest := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"compact me"}]}`)
	streamRequest := []byte(`{"model":"gpt-5.4","stream":true,"input":[{"role":"user","content":"compact me"},{"type":"compaction_trigger"}]}`)

	for _, ptMode := range []bool{false, true} {
		// 11h. Direct JSON: zero usage inside an error member fails closed.
		upZero := &httpUpstreamRecorder{responses: []*http.Response{jsonResponse(http.StatusOK, `{"error":{"usage":{"input_tokens":0,"output_tokens":0}}}`)}}
		recZero := httptest.NewRecorder()
		cZero, _ := gin.CreateTestContext(recZero)
		cZero.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(compactRequest))
		_, errZero := openAIClientToolsTestService(upZero).Forward(ctx, cZero, newAccount(311, ptMode), compactRequest)
		require.Error(t, errZero, "pt=%v", ptMode)
		require.Len(t, upZero.requests, 1, "pt=%v", ptMode)
		require.Equal(t, http.StatusBadGateway, recZero.Code, "pt=%v", ptMode)
		require.False(t, errors.As(errZero, &failoverErr), "pt=%v", ptMode)

		// 11i. Live explicit compact stream.
		for _, tc := range []struct {
			name    string
			body    string
			wantErr bool
		}{
			{
				name:    "a different item cannot erase a failed done",
				body:    frame("response.output_item.done", incompleteDone) + frame("response.output_item.done", validDone) + frame("response.completed", completedEmpty),
				wantErr: true,
			},
			{
				name:    "event name says completed, payload says delta",
				body:    frame("response.output_item.done", validDone) + frame("response.completed", deltaPayload) + frame("response.completed", completedEmpty),
				wantErr: true,
			},
			{
				name:    "terminal payload never finished",
				body:    frame("response.output_item.done", validDone) + "event: response.completed\ndata: {\"type\":\"response.completed\",\n\n",
				wantErr: true,
			},
			{
				name:    "terminal event name after its payload",
				body:    frame("response.output_item.done", validDone) + "data: " + deltaPayload + "\nevent: response.completed\n\n" + frame("response.completed", completedEmpty),
				wantErr: true,
			},
			{
				name: "payloads split across data lines",
				body: splitDone + splitCompleted,
			},
		} {
			upStream := &httpUpstreamRecorder{responses: []*http.Response{sseResponse(tc.body)}}
			recStream := httptest.NewRecorder()
			cStream, _ := gin.CreateTestContext(recStream)
			MarkOpenAINativeCompactionV2(cStream)
			cStream.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(streamRequest))
			_, errStream := openAIClientToolsTestService(upStream).Forward(ctx, cStream, newAccount(312, ptMode), streamRequest)
			require.Len(t, upStream.requests, 1, "case=%s pt=%v", tc.name, ptMode)
			if tc.wantErr {
				require.Error(t, errStream, "case=%s pt=%v", tc.name, ptMode)
				require.False(t, errors.As(errStream, &failoverErr), "case=%s pt=%v", tc.name, ptMode)
				require.NotContains(t, recStream.Body.String(), "response.completed", "case=%s pt=%v", tc.name, ptMode)
			} else {
				require.NoError(t, errStream, "case=%s pt=%v", tc.name, ptMode)
				final, ok := extractCodexFinalResponse(recStream.Body.String())
				require.True(t, ok, "case=%s pt=%v body=%s", tc.name, ptMode, recStream.Body.String())
				require.Equal(t, "completed", gjson.GetBytes(final, "status").String(), "case=%s pt=%v", tc.name, ptMode)
				require.Contains(t, recStream.Body.String(), cipher, "case=%s pt=%v", tc.name, ptMode)
			}
		}

		// 11j. Negotiated second hop, buffered and client-streamed.
		for _, wantStream := range []bool{false, true} {
			for _, tc := range []struct {
				name    string
				body    string
				wantErr bool
			}{
				{
					name:    "outer error on the completed frame",
					body:    frame("response.completed", outerErrorCheckpoint),
					wantErr: true,
				},
				{
					name:    "error envelope on an earlier frame",
					body:    frame("response.in_progress", `{"type":"response.in_progress","response":{"error":{"message":"boom"}}}`) + frame("response.completed", completedCheckpoint),
					wantErr: true,
				},
				{
					name:    "event name says completed, payload says delta",
					body:    frame("response.completed", deltaPayload) + frame("response.completed", completedCheckpoint),
					wantErr: true,
				},
				{
					name: "payloads split across data lines",
					body: splitDone + splitCompleted,
				},
			} {
				upNeg := &httpUpstreamRecorder{responses: []*http.Response{
					jsonResponse(http.StatusNotFound, `{"error":{"code":"route_not_found"}}`),
					sseResponse(tc.body),
				}}
				recNeg := httptest.NewRecorder()
				cNeg, _ := gin.CreateTestContext(recNeg)
				if wantStream {
					MarkOpenAICompactNegotiationClientStream(cNeg)
				}
				cNeg.Request = httptest.NewRequest(http.MethodPost, "/v1/responses/compact", bytes.NewReader(compactRequest))
				_, errNeg := openAIClientToolsTestService(upNeg).Forward(ctx, cNeg, newAccount(313, ptMode), compactRequest)
				require.Len(t, upNeg.requests, 2, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
				if tc.wantErr {
					require.Error(t, errNeg, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.False(t, errors.As(errNeg, &failoverErr), "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.NotContains(t, recNeg.Body.String(), "response.completed", "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.NotContains(t, recNeg.Body.String(), "response.compaction", "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.NotContains(t, recNeg.Body.String(), cipher, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
				} else {
					require.NoError(t, errNeg, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.Equal(t, http.StatusOK, recNeg.Code, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
					require.Contains(t, recNeg.Body.String(), cipher, "case=%s pt=%v stream=%v", tc.name, ptMode, wantStream)
				}
			}
		}
	}
}
