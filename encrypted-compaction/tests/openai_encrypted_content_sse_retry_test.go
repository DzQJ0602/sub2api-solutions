package service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const encryptedSSERetryFailure = `{"type":"response.failed","response":{"id":"rejected-attempt","status":"failed","error":{"code":"invalid_encrypted_content","message":"Encrypted reasoning rejected"}}}`

func encryptedSSERetryEvent(payload string) string {
	return "data: " + payload + "\n\n"
}

type encryptedSSERetryBody struct {
	io.Reader
	closed bool
}

func (b *encryptedSSERetryBody) Close() error {
	b.closed = true
	return nil
}

func TestForwardEncryptedContentSSERetry(t *testing.T) {
	const singleInput = `[{"type":"reasoning","encrypted_content":"synthetic-foreign-cipher","summary":[{"type":"summary_text","text":"keep summary"}]},{"role":"user","content":"continue task"},{"type":"function_call","call_id":"call_history","name":"inspect","arguments":"{}"},{"type":"function_call_output","call_id":"call_history","output":"keep result"}]`
	const httpFailure = `{"error":{"code":"invalid_encrypted_content","message":"Encrypted reasoning rejected"}}`
	const success = `{"type":"response.completed","response":{"id":"accepted-attempt","status":"completed","usage":{"input_tokens":1,"output_tokens":1}}}`
	failure := encryptedSSERetryEvent(encryptedSSERetryFailure)
	preamble := encryptedSSERetryEvent(`{"type":"response.created","response":{"id":"rejected-attempt","padding":"` + strings.Repeat("p", 20000) + `"}}`)
	cases := []struct {
		name       string
		input      string
		first      string
		firstHTTP  bool
		second     string
		secondHTTP bool
		calls      int
		success    bool
	}{
		{name: "staged metadata then failure", first: preamble + failure, calls: 2, success: true},
		{name: "bare error", first: encryptedSSERetryEvent(`{"type":"error","error":{"code":"invalid_encrypted_content","message":"rejected"}}`), calls: 2, success: true},
		{name: "thinking signature alias", first: encryptedSSERetryEvent(`{"type":"response.failed","response":{"error":{"code":"thinking_signature_invalid","message":"The encrypted content synt...pher could not be verified. Reason: Encrypted content could not be decrypted or parsed."}}}`), calls: 2, success: true},
		{name: "text already delivered", first: streamLineageDeltaEvent + failure, calls: 1},
		{name: "tool already delivered", first: encryptedSSERetryEvent(`{"type":"response.output_item.added","item":{"type":"function_call","name":"execute","call_id":"call_live","arguments":"{}"}}`) + failure, calls: 1},
		{name: "reasoning already delivered", first: encryptedSSERetryEvent(`{"type":"response.reasoning_summary_text.delta","delta":"reasoning already visible"}`) + failure, calls: 1},
		{name: "multiple ciphertexts", input: `[{"type":"reasoning","encrypted_content":"one"},{"type":"reasoning","encrypted_content":"two"},{"role":"user","content":"continue task"}]`, first: failure, calls: 1},
		{name: "only compaction history", input: `[{"type":"compaction","encrypted_content":"only-history"},{"role":"user","content":"continue task"}]`, first: failure, calls: 1},
		{name: "encrypted agent task", input: `[{"type":"agent_message","encrypted_content":"only-task","content":[{"type":"input_text","text":"readable header"}]}]`, first: failure, calls: 1},
		{name: "no ciphertext", input: `[{"role":"user","content":"continue task"}]`, first: failure, calls: 1},
		{name: "second SSE failure", first: failure, second: failure, calls: 2},
		{name: "HTTP then SSE share budget", first: httpFailure, firstHTTP: true, second: failure, calls: 2},
		{name: "SSE then HTTP share budget", first: failure, second: httpFailure, secondHTTP: true, calls: 2},
	}
	for _, accountType := range []string{AccountTypeAPIKey, AccountTypeOAuth} {
		for _, timeout := range []int{0, 5} {
			for _, tc := range cases {
				t.Run(fmt.Sprintf("%s/timeout=%d/%s", accountType, timeout, tc.name), func(t *testing.T) {
					input := tc.input
					if input == "" {
						input = singleInput
					}
					body := []byte(`{"model":"gpt-6-luna","stream":true,"instructions":"test","input":` + input + `}`)
					canonical := append([]byte(nil), body...)
					response := func(data, state string, isHTTP bool) *http.Response {
						resp := newStreamLineageSSEResponse(data)
						resp.Header.Set("X-Codex-Turn-State", state)
						resp.Header.Set("X-Request-Id", state)
						if isHTTP {
							resp.StatusCode = http.StatusBadRequest
							resp.Header.Set("Content-Type", "application/json")
						}
						return resp
					}
					second := tc.second
					if second == "" {
						second = encryptedSSERetryEvent(success)
					}
					firstResp := response(tc.first, "rejected-state", tc.firstHTTP)
					tracked := &encryptedSSERetryBody{Reader: firstResp.Body}
					firstResp.Body = tracked
					upstream := &httpUpstreamSequenceRecorder{responses: []*http.Response{
						firstResp, response(second, "accepted-state", tc.secondHTTP),
					}}
					svc := newStreamLineageHTTPService(upstream)
					svc.cfg.Gateway.OpenAIFirstOutputTimeoutSeconds = timeout
					account := newStreamLineageHTTPAccount()
					account.Type = accountType
					account.Credentials["access_token"] = "synthetic-access-token"
					c, rec := newStreamLineageTestContext("synthetic-sse-retry")
					result, err := svc.Forward(context.Background(), c, account, body)
					require.Equal(t, canonical, body, "canonical request must remain immutable")
					require.Equal(t, tc.calls, upstream.callCount)
					if tc.success {
						require.NoError(t, err)
						require.NotNil(t, result)
						require.True(t, tracked.closed, "close rejected response before retry")
						require.NotContains(t, rec.Body.String(), "rejected-attempt")
						require.NotContains(t, rec.Body.String(), "invalid_encrypted_content")
						require.Equal(t, "accepted-state", rec.Header().Get("X-Codex-Turn-State"))
						require.Equal(t, "accepted-state", rec.Header().Get("X-Request-Id"))
						require.Contains(t, rec.Body.String(), "accepted-attempt")
					} else {
						require.Error(t, err)
						var failover *UpstreamFailoverError
						require.NotErrorAs(t, err, &failover, "invalid history must not rotate accounts")
						require.Contains(t, rec.Body.String(), "encrypted_content")
					}
					if tc.calls == 2 {
						retry := upstream.bodies[1]
						require.Equal(t, upstream.reqs[0].Header.Get("Authorization"), upstream.reqs[1].Header.Get("Authorization"), "same-account recovery must retain the upstream identity")
						require.Equal(t, gjson.GetBytes(upstream.bodies[0], "model").String(), gjson.GetBytes(retry, "model").String())
						require.False(t, gjson.GetBytes(retry, "input.0.encrypted_content").Exists())
						require.Equal(t, "keep summary", gjson.GetBytes(retry, "input.0.summary.0.text").String())
						require.Equal(t, "continue task", gjson.GetBytes(retry, "input.1.content").String())
						// OAuth normalizes call IDs before the first upstream attempt.
						// Recovery must preserve that normalized call/result pairing.
						historyCallID := gjson.GetBytes(upstream.bodies[0], "input.2.call_id").String()
						require.NotEmpty(t, historyCallID)
						require.Equal(t, historyCallID, gjson.GetBytes(upstream.bodies[0], "input.3.call_id").String())
						require.Equal(t, historyCallID, gjson.GetBytes(retry, "input.2.call_id").String())
						require.Equal(t, historyCallID, gjson.GetBytes(retry, "input.3.call_id").String())
						require.Equal(t, "keep result", gjson.GetBytes(retry, "input.3.output").String())
					}
				})
			}
		}
	}
}

type encryptedBareStreamCase struct {
	name, stream, terminal           string
	outputTokens, imageTokens, calls int
	readErr                          error
	omitTerminalUsage                bool
	wantEvents                       []string
}

func encryptedBareStreamCases() []encryptedBareStreamCase {
	failed := func(output string) string {
		return "event: response.failed\n" + encryptedSSERetryEvent(`{"type":"response.failed","response":{"id":"resp_A","error":{"code":"invalid_encrypted_content","message":"terminal rejection"},"usage":{"input_tokens":3,"output_tokens":`+output+`}}}`)
	}
	completed := `{"type":"response.completed","response":{"id":"resp_A","usage":{"input_tokens":3,"output_tokens":7}}}`
	bare := "event: error\n" + encryptedSSERetryEvent(`{"type":"error","error":{"code":"invalid_encrypted_content","message":"bare rejection"}}`)
	imageProgress := encryptedSSERetryEvent(encryptedWSImageProgress)
	failureWithoutUsage := encryptedSSERetryEvent(strings.Replace(encryptedSSERetryFailure, "rejected-attempt", "resp_rejected", 1))
	cases := []encryptedBareStreamCase{
		{name: "completed", stream: bare + "event: response.completed\n" + encryptedSSERetryEvent(completed), terminal: "response.completed", outputTokens: 7, calls: 1},
		{name: "done", stream: bare + encryptedSSERetryEvent(strings.Replace(completed, "response.completed", "response.done", 1)), terminal: "response.done", outputTokens: 7, calls: 1},
		{name: "billed failure", stream: bare + failed("1"), terminal: "response.failed", outputTokens: 1, calls: 1},
		{name: "unbilled failure", stream: bare + failed("0"), terminal: "response.completed", outputTokens: 1, calls: 2},
		{name: "nonrecoverable failure", stream: bare + strings.Replace(failed("0"), "invalid_encrypted_content", "server_error", 1), terminal: "response.failed", calls: 1},
		{name: "prior output usage", stream: bare + encryptedSSERetryEvent(`{"type":"response.in_progress","response":{"usage":{"output_tokens":2}}}`) + failed("0"), terminal: "response.failed", calls: 1},
		{name: "delta then unbilled failure", stream: bare + streamLineageDeltaEvent + failed("0"), terminal: "response.failed", calls: 1},
		{name: "clean EOF", stream: bare, terminal: "response.completed", outputTokens: 1, calls: 2},
		{name: "broken stream", stream: bare, readErr: io.ErrUnexpectedEOF, calls: 1},
		{name: "image usage then failure without usage", stream: imageProgress + failureWithoutUsage,
			terminal: "response.failed", imageTokens: 1, calls: 1, omitTerminalUsage: true, wantEvents: []string{"response.in_progress", "response.failed"}},
		{name: "image usage then bare EOF", stream: imageProgress + bare, imageTokens: 1, calls: 1},
		{name: "bare then image usage then EOF", stream: bare + imageProgress, imageTokens: 1, calls: 1},
	}
	for _, kind := range []string{"incomplete", "cancelled", "canceled"} {
		event := "response." + kind
		cases = append(cases, encryptedBareStreamCase{
			name: kind, stream: encryptedSSERetryEvent(encryptedWSCreated) + bare + "event: " + event + "\n" +
				encryptedSSERetryEvent(`{"type":"`+event+`","response":{"id":"resp_rejected","status":"`+kind+`","usage":{"output_tokens":3}}}`),
			terminal: event, outputTokens: 3, calls: 1, wantEvents: []string{"response.created", event},
		})
	}
	return cases
}

func (tc encryptedBareStreamCase) upstream() *httpUpstreamSequenceRecorder {
	resp := newStreamLineageSSEResponse(tc.stream)
	if tc.readErr != nil {
		resp.Body = io.NopCloser(io.MultiReader(resp.Body, iotest.ErrReader(tc.readErr)))
	}
	return &httpUpstreamSequenceRecorder{responses: []*http.Response{resp, newStreamLineageSSEResponse(streamLineageDoneEvent)}}
}

func TestForwardEncryptedBareErrorOutcome(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		for _, accountType := range []string{AccountTypeAPIKey, AccountTypeOAuth} {
			for _, tc := range encryptedBareStreamCases() {
				t.Run(fmt.Sprintf("passthrough=%t/%s/%s", passthrough, accountType, tc.name), func(t *testing.T) {
					upstream := tc.upstream()
					svc := newStreamLineageHTTPService(upstream)
					account := newStreamLineageHTTPAccount()
					account.Type = accountType
					account.Credentials["access_token"] = "synthetic-token"
					account.Extra = map[string]any{"openai_passthrough": passthrough}
					c, rec := newStreamLineageTestContext("pending-bare")
					body := []byte(`{"model":"gpt-5.1","stream":true,"instructions":"test","input":[{"type":"reasoning","encrypted_content":"opaque","summary":[{"type":"summary_text","text":"keep"}]},{"role":"user","content":"continue"}]}`)
					result, err := svc.Forward(context.Background(), c, account, body)
					require.Equal(t, tc.calls, upstream.callCount)
					wire := rec.Body.String()
					if tc.terminal == "" {
						require.Error(t, err)
						if !passthrough && accountType == AccountTypeAPIKey {
							require.Contains(t, wire, "event: error\ndata:")
							require.Contains(t, wire, "bare rejection")
						} else {
							require.Contains(t, wire, "response.failed")
						}
						return
					}
					if tc.terminal == "response.failed" {
						require.Error(t, err)
					} else {
						require.NoError(t, err)
						require.NotNil(t, result)
						require.Equal(t, tc.outputTokens, result.Usage.OutputTokens)
					}
					if strings.Contains(tc.stream, streamLineageDeltaEvent) && !passthrough && accountType == AccountTypeAPIKey {
						require.Contains(t, wire, "event: error\ndata:")
						require.Contains(t, wire, "partial")
						require.Contains(t, wire, "bare rejection")
						require.Less(t, strings.Index(wire, "bare rejection"), strings.Index(wire, "partial"))
					} else {
						require.NotContains(t, wire, "event: error")
						require.NotContains(t, wire, "bare rejection")
					}
					var events, terminalTypes []string
					forEachOpenAISSEFrame(wire, func(event string, frame []byte) {
						events = append(events, event)
						if event == "response.in_progress" && tc.imageTokens > 0 {
							require.EqualValues(t, tc.imageTokens, gjson.GetBytes(frame, "response.usage.output_tokens_details.image_tokens").Int())
						}
						if isOpenAIWSTerminalEvent(event) {
							terminalTypes = append(terminalTypes, event)
							tokens := gjson.GetBytes(frame, "response.usage.output_tokens")
							require.Equal(t, !tc.omitTerminalUsage, tokens.Exists())
							require.EqualValues(t, tc.outputTokens, tokens.Int())
						}
					})
					if tc.wantEvents != nil {
						require.Equal(t, tc.wantEvents, events)
					}
					require.Equal(t, []string{tc.terminal}, terminalTypes)
					if tc.calls == 1 && tc.terminal != "response.failed" {
						require.False(t, svc.getOpenAIWSStateStore().HasAnySessionInvalidEncryptedContent())
					}
				})
			}
		}
	}
}

// Release the upstream tail only after the client can consume the full billed
// event. This catches implementations that wait for the failure or EOF to flush.
type billedPreludeFlushWriter struct {
	gin.ResponseWriter
	afterFlush func()
}

func (w *billedPreludeFlushWriter) FlushError() error {
	if err := FlushGatewayResponse(w.ResponseWriter); err != nil {
		return err
	}
	w.afterFlush()
	return nil
}

func TestOpenAIHTTPBilledPreludePreventsFailover(t *testing.T) {
	const failed = `{"type":"response.failed","response":{"id":"resp_rejected","error":{"code":"rate_limit_exceeded","status_code":429,"message":"Rate limit exceeded"}}}`
	const escapedProgress = `{"type":"response.in_progress","response":{"id":"resp_rejected","\u0075sage":{"output_tokens":3,"output_tokens_details":{"image_tokens":1}}}}`
	for _, mode := range []string{"native", "passthrough", "bridge"} {
		for _, outcome := range []string{"429", "EOF", "unexpected EOF", "escaped usage then unexpected EOF"} {
			t.Run(mode+"/"+outcome, func(t *testing.T) {
				progress := encryptedWSImageProgress
				wantOutputTokens := 0
				if outcome == "escaped usage then unexpected EOF" {
					progress = escapedProgress
					wantOutputTokens = 3
				}
				prelude := encryptedSSERetryEvent(encryptedWSCreated) + encryptedSSERetryEvent(progress)
				var tail io.Reader = strings.NewReader("")
				switch outcome {
				case "429":
					tail = strings.NewReader(encryptedSSERetryEvent(failed))
				case "unexpected EOF", "escaped usage then unexpected EOF":
					tail = iotest.ErrReader(io.ErrUnexpectedEOF)
				}
				delivered := make(chan struct{})
				releaseTail := sync.OnceFunc(func() { close(delivered) })
				resp := newStreamLineageSSEResponse(prelude)
				resp.Body = io.NopCloser(io.MultiReader(resp.Body, &encryptedRetryWaitBody{Reader: tail, waitFor: delivered}))
				upstream := &httpUpstreamSequenceRecorder{responses: []*http.Response{resp}}
				svc := newStreamLineageHTTPService(upstream)
				account := newStreamLineageHTTPAccount()
				account.Extra = map[string]any{"openai_passthrough": mode == "passthrough"}
				c, rec := newStreamLineageTestContext("billed-prelude")
				body := []byte(streamLineageTestBody)
				var events []string
				observe := func(kind string, frame []byte) {
					events = append(events, kind)
					switch kind {
					case "response.in_progress":
						require.EqualValues(t, 1, gjson.GetBytes(frame, "response.usage.output_tokens_details.image_tokens").Int())
					case "response.failed":
						require.Equal(t, "rate_limit_exceeded", gjson.GetBytes(frame, "response.error.code").String())
					}
				}
				var result *OpenAIForwardResult
				var err error
				if mode == "bridge" {
					result, err = svc.proxyOpenAIWSHTTPBridgeTurn(context.Background(), c, account, "test-token", body, len(body),
						"gpt-5.1", "", "", "", "", 1, func(frame []byte) error {
							kind := gjson.GetBytes(frame, "type").String()
							observe(kind, frame)
							if kind == "response.in_progress" {
								releaseTail()
							}
							return nil
						})
				} else {
					c.Writer = &billedPreludeFlushWriter{ResponseWriter: c.Writer, afterFlush: func() {
						wire := rec.Body.String()
						if strings.HasSuffix(wire, "\n\n") && strings.Contains(wire, `"response.in_progress"`) {
							releaseTail()
						}
					}}
					result, err = svc.Forward(context.Background(), c, account, body)
					forEachOpenAISSEFrame(rec.Body.String(), observe)
				}

				var failover *UpstreamFailoverError
				require.NotErrorAs(t, err, &failover)
				require.Equal(t, 1, upstream.callCount)
				require.NotNil(t, result)
				require.Equal(t, 1, result.Usage.ImageOutputTokens)
				require.Equal(t, wantOutputTokens, result.Usage.OutputTokens)
				require.False(t, result.SucceededForScheduling())
				want := []string{"response.created", "response.in_progress"}
				switch outcome {
				case "429":
					if mode == "bridge" {
						require.NoError(t, err)
						require.Equal(t, "response.failed", result.UpstreamTerminalEvent)
					} else {
						require.ErrorContains(t, err, "Rate limit exceeded")
					}
					want = append(want, "response.failed")
				case "EOF":
					require.ErrorContains(t, err, "terminal event")
				case "unexpected EOF", "escaped usage then unexpected EOF":
					require.ErrorIs(t, err, io.ErrUnexpectedEOF)
					if mode == "native" {
						want = append(want, "error")
					}
				}
				require.Equal(t, want, events)
			})
		}
	}
}

func TestOpenAIWSEscapedProgressUsage(t *testing.T) {
	frame := []byte(`{"type":"response.in_progress","response":{"\u0075sage":{"output_tokens":3}}}`)
	require.True(t, openAIWSMessageShouldParseUsage("response.in_progress", frame))
	var total OpenAIUsage
	parseOpenAIWSResponseUsageFromCompletedEvent(frame, &total)
	require.Equal(t, 3, total.OutputTokens)
}

func TestEncryptedSSERetryClassification(t *testing.T) {
	for _, tc := range []struct {
		name, payload, event string
		matched              bool
	}{
		{"nested failed", encryptedSSERetryFailure, "response.failed", true},
		{"bare root", `{"type":"error","code":"invalid_encrypted_content","message":"rejected"}`, "error", true},
		{"bare nested", `{"type":"error","error":{"code":"invalid_encrypted_content"}}`, "error", true},
		{"overload", `{"type":"response.failed","response":{"error":{"code":"server_error","message":"Please retry later"}}}`, "response.failed", false},
		{"conflicting explicit code", `{"type":"error","code":"server_error","message":"The encrypted content could not be verified. Reason: Encrypted content could not be decrypted or parsed."}`, "error", false},
		{"missing explicit code", `{"type":"error","message":"The encrypted content could not be verified. Reason: Encrypted content could not be decrypted or parsed."}`, "error", false},
		{"different thinking signature", `{"type":"error","code":"thinking_signature_invalid","message":"unrelated signature"}`, "error", false},
		{"nonterminal", encryptedSSERetryFailure, "response.output_text.delta", false},
		{"truncated JSON", `{"type":"error","code":"invalid_encrypted_content"`, "error", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.matched, isOpenAIInvalidEncryptedContentSSE([]byte(tc.payload), tc.event))
		})
	}
}

func TestEncryptedSSERetryEligibility(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		allowed     bool
	}{
		{"single reasoning", `[{"type":"reasoning","encrypted_content":"one"}]`, true},
		{"object reasoning", `{"type":"reasoning","encrypted_content":"one"}`, true},
		{"multiple reasoning", `[{"type":"reasoning","encrypted_content":"one"},{"type":"reasoning","encrypted_content":"two"}]`, false},
		{"opaque compaction", `[{"type":"compaction","encrypted_content":"history"}]`, false},
		{"compaction summary", `[{"type":"compaction_summary","encrypted_content":"history"}]`, false},
		{"reasoning plus compaction", `[{"type":"reasoning","encrypted_content":"one"},{"type":"compaction","encrypted_content":"history"}]`, false},
		{"reasoning plus agent task", `[{"type":"reasoning","encrypted_content":"one"},{"type":"agent_message","encrypted_content":"task"}]`, false},
		{"null is not a rejected ciphertext", `[{"type":"reasoning","encrypted_content":null}]`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.allowed, openAICanRecoverEncryptedReasoningSSE([]byte(`{"input":`+tc.input+`}`)))
		})
	}
}

func TestEncryptedSSERetryCanceledOrCommitted(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%t", canceled), func(t *testing.T) {
			c, rec := newStreamLineageTestContext("synthetic-sse-guard")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx = context.WithValue(ctx, openAIEncryptedContentRecoveryContextKey{}, openAIEncryptedContentRecoveryPolicy{body: []byte(streamLineageTestBody)})
			if canceled {
				cancel()
			} else {
				_, err := c.Writer.WriteString(": already committed\n\n")
				require.NoError(t, err)
				c.Writer.Flush()
			}
			svc := newStreamLineageHTTPService(nil)
			_, err := svc.handleStreamingResponseWithReasoning(ctx, newStreamLineageSSEResponse(encryptedSSERetryEvent(encryptedSSERetryFailure)), c, newStreamLineageHTTPAccount(), time.Now(), "gpt-6-luna", "gpt-6-luna", "")
			require.Error(t, err)
			var signal *openAIEncryptedContentRecoverySignal
			require.NotErrorAs(t, err, &signal)
			if !canceled {
				require.Contains(t, rec.Body.String(), "invalid_encrypted_content")
			}
		})
	}
}

const encryptedToolDiagnostic = "Encrypted function output content could not be decrypted or decoded."

func TestForwardEncryptedToolOutputRecovery(t *testing.T) {
	const input = `[{"type":"reasoning","encrypted_content":"healthy"},{"type":"compaction","encrypted_content":"history"},{"type":"function_call","call_id":"call_1","name":"inspect","arguments":"{}"},{"type":"function_call_output","call_id":"call_1","output":[{"type":"input_text","text":"readable"},{"type":"encrypted_content","data":"old"},{"type":"input_image","image_url":"original"}]},{"type":"agent_message","encrypted_content":"new-task"}]`
	body := []byte(`{"model":"gpt-5.1","stream":true,"input":` + input + "}")
	const rejection = `{"code":"invalid_encrypted_content","message":"` + encryptedToolDiagnostic + `"}`
	for _, transport := range []struct {
		http400, passthrough bool
	}{{true, false}, {false, false}, {true, true}, {false, true}} {
		t.Run(fmt.Sprintf("http400=%t/passthrough=%t", transport.http400, transport.passthrough), func(t *testing.T) {
			failure := newStreamLineageSSEResponse(encryptedSSERetryEvent(`{"type":"response.failed","response":{"error":` + rejection + "}}"))
			if transport.http400 {
				failure.StatusCode = http.StatusBadRequest
				failure.Header.Set("Content-Type", "application/json")
				failure.Body = io.NopCloser(strings.NewReader(`{"error":` + rejection + "}"))
			}
			upstream := &httpUpstreamSequenceRecorder{responses: []*http.Response{failure}}
			for i := 0; i < 4; i++ {
				upstream.responses = append(upstream.responses, newStreamLineageSSEResponse(streamLineageDoneEvent))
			}
			svc := newStreamLineageHTTPService(upstream)
			for i := 0; i < 4; i++ {
				c, _ := newStreamLineageTestContext("tool-lineage")
				account := newStreamLineageHTTPAccount()
				account.Extra = map[string]any{"openai_passthrough": transport.passthrough}
				keyID := int64(11)
				if i == 1 {
					account.ID++
				}
				if i == 2 {
					keyID++
				}
				c.Set("api_key", &APIKey{ID: keyID})
				_, err := svc.Forward(context.Background(), c, account, body)
				require.NoError(t, err)
			}
			require.Len(t, upstream.bodies, 5)
			for i, sent := range upstream.bodies {
				require.Equal(t, "healthy", gjson.GetBytes(sent, "input.0.encrypted_content").String())
				require.Equal(t, "history", gjson.GetBytes(sent, "input.1.encrypted_content").String())
				require.Equal(t, "new-task", gjson.GetBytes(sent, "input.4.encrypted_content").String())
				require.Equal(t, "readable", gjson.GetBytes(sent, "input.3.output.0.text").String())
				require.Equal(t, "original", gjson.GetBytes(sent, "input.3.output.2.image_url").String())
				block := gjson.GetBytes(sent, "input.3.output.1")
				if i == 1 || i == 4 {
					require.Equal(t, "input_text", block.Get("type").String())
					require.Equal(t, openAIEncryptedToolPlaceholder, block.Get("text").String())
					require.False(t, block.Get("data").Exists())
				} else {
					require.Equal(t, "old", block.Get("data").String())
				}
			}
		})
	}
}

func TestEncryptedToolRetryPreservesNewBlocksAndReplay(t *testing.T) {
	failed := []byte(`{"input":{"type":"custom_tool_call_output","output":[{"payload":"old","type":"encrypted_content"}]}}`)
	rejection := []byte(`{"type":"error","error":{"code":"invalid_encrypted_content","message":"` + encryptedToolDiagnostic + `"}}`)
	retry := newOpenAIEncryptedToolRetry(failed, rejection)
	require.NotNil(t, retry)
	require.Equal(t, openAIEncryptedToolPlaceholder, gjson.GetBytes(retry.body, "input.output.0.text").String())
	require.Nil(t, newOpenAIEncryptedToolRetry(retry.body, rejection))
	envelope := []byte(`{"type":"response.create","model":"gpt-6.2-astra","response":` + string(failed) + "}")
	wrapped := newOpenAIEncryptedToolRetry(envelope, rejection)
	require.NotNil(t, wrapped)
	require.Equal(t, "gpt-6.2-astra", gjson.GetBytes(wrapped.body, "model").String())
	require.Equal(t, openAIEncryptedToolPlaceholder, gjson.GetBytes(wrapped.body, "response.input.output.0.text").String())
	original := json.RawMessage(`{"type":"custom_tool_call_output","output":[{"type":"encrypted_content","payload":"old"},{"type":"encrypted_content","payload":"new"}]}`)
	items, count := stripOpenAIInvalidEncryptedContentFromReplayItems([]json.RawMessage{original}, openAIEncryptedDigestSet(retry.keys))
	require.Equal(t, 1, count)
	require.Equal(t, openAIEncryptedToolPlaceholder, gjson.GetBytes(items[0], "output.0.text").String())
	require.Equal(t, "new", gjson.GetBytes(items[0], "output.1.payload").String())
	require.Equal(t, "old", gjson.GetBytes(original, "output.0.payload").String())
}

func TestForwardEncryptedToolRetryBudgetAndOutputBoundary(t *testing.T) {
	const body = `{"model":"gpt-5.1","stream":true,"input":[{"type":"reasoning","encrypted_content":"healthy"},{"type":"function_call_output","call_id":"call_1","output":[{"type":"encrypted_content","data":"bad"}]}]}`
	failed := encryptedSSERetryEvent(`{"type":"response.failed","response":{"error":{"code":"invalid_encrypted_content","message":"` + encryptedToolDiagnostic + `"}}}`)
	for _, tc := range []struct {
		name, first string
		calls       int
	}{
		{"already delivered", streamLineageDeltaEvent + failed, 1},
		{"second rejection", failed, 2},
		{"generic rejection", encryptedSSERetryEvent(encryptedSSERetryFailure), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := &httpUpstreamSequenceRecorder{responses: []*http.Response{
				newStreamLineageSSEResponse(tc.first), newStreamLineageSSEResponse(failed),
			}}
			svc := newStreamLineageHTTPService(upstream)
			c, _ := newStreamLineageTestContext("tool-budget")
			_, err := svc.Forward(context.Background(), c, newStreamLineageHTTPAccount(), []byte(body))
			require.Error(t, err)
			require.Len(t, upstream.bodies, tc.calls)
			for _, sent := range upstream.bodies {
				require.Equal(t, "healthy", gjson.GetBytes(sent, "input.0.encrypted_content").String())
			}
		})
	}
}

func writeEncryptedRetryQueueHeartbeat(t *testing.T, c *gin.Context) {
	t.Helper()
	c.Header("Content-Type", "text/event-stream")
	n, err := c.Writer.WriteString(":\n\n")
	require.NoError(t, err)
	c.Set(GatewayStreamHeartbeatBytesKey, c.GetInt(GatewayStreamHeartbeatBytesKey)+n)
	c.Writer.Flush()
}

func TestEncryptedRetryHeartbeatAccounting(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		t.Run(fmt.Sprintf("wrapped=%t", wrapped), func(t *testing.T) {
			c, _ := newStreamLineageTestContext("count-heartbeats")
			defer WrapOpenAIResponsesHeaderWait(c, wrapped)()
			writeEncryptedRetryQueueHeartbeat(t, c)
			if wrapped {
				w := c.Writer.(*openAIHeaderWaitWriter)
				require.True(t, w.committed)
				stop := startOpenAIHeaderWaitKeepaliveInterval(c, w, time.Hour)
				defer stop()
				k := c.Writer.(*openAICompactKeepaliveWriter).k
				require.True(t, k.beat())
				require.Equal(t, -1, OpenAICompactKeepaliveAdjustedWrittenSize(c))
				stop()
				stop()
			}
			n, err := c.Writer.WriteString(": keepalive\n\n")
			require.NoError(t, err)
			recordOpenAIStreamKeepaliveBytes(c, n)
			require.False(t, openAIStreamClientOutputStarted(c, false))
			_, err = c.Writer.WriteString("x")
			require.NoError(t, err)
			require.Equal(t, 1, OpenAICompactKeepaliveAdjustedWrittenSize(c))
			require.True(t, openAIStreamClientOutputStarted(c, false))
		})
	}
}

func TestEncryptedRetryAfterQueueHeartbeat(t *testing.T) {
	const rejectedID = "resp_rejected_queue"
	const preamble = "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"" + rejectedID + "\"}}\n\n" +
		"event: response.in_progress\ndata: {\"type\":\"response.in_progress\",\"response\":{\"id\":\"" + rejectedID + "\"}}\n\n"
	const history = `{"role":"user","content":"continue"}`
	const tool = `{"type":"function_call","call_id":"call_1","name":"inspect","arguments":"{}"},{"type":"function_call_output","call_id":"call_1","output":[{"type":"input_text","text":"keep result"},{"type":"encrypted_content","data":"bad-tool-block"}]}`
	locatorError := gjson.Get(locatorFailure("AAAA...ZZZ1"), "error").Raw
	for _, passthrough := range []bool{false, true} {
		for _, tc := range []struct {
			name, input, rejection string
			http400                bool
		}{
			{"locator HTTP", locatorInput(locatorA) + "," + locatorInput(locatorB), locatorError, true},
			{"locator SSE", locatorInput(locatorA) + "," + locatorInput(locatorB), locatorError, false},
			{"tool SSE", locatorInput(locatorB) + "," + tool, `{"code":"invalid_encrypted_content","message":"` + encryptedToolDiagnostic + `"}`, false},
			{"redacted single", locatorInput(locatorA), `{"code":"invalid_encrypted_content","message":"` + openAIEncryptedErrorRedacted + `"}`, false},
			{"redacted HTTP", locatorInput(locatorA) + "," + locatorInput(locatorB), `{"code":"invalid_encrypted_content","message":"` + openAIEncryptedErrorRedacted + `"}`, true},
			{"redacted SSE", locatorInput(locatorA) + "," + locatorInput(locatorB), `{"code":"invalid_encrypted_content","message":"` + openAIEncryptedErrorRedacted + `"}`, false},
		} {
			t.Run(fmt.Sprintf("passthrough=%t/%s", passthrough, tc.name), func(t *testing.T) {
				rejected := newStreamLineageSSEResponse(preamble + "event: response.failed\n" +
					encryptedSSERetryEvent(`{"type":"response.failed","response":{"id":"`+rejectedID+`","metadata":{"padding":"`+
						strings.Repeat("x", 70<<10)+`"},"error":`+tc.rejection+`}}`))
				if tc.http400 {
					rejected.StatusCode = http.StatusBadRequest
					rejected.Header.Set("Content-Type", "application/json")
					rejected.Body = io.NopCloser(strings.NewReader(`{"error":` + tc.rejection + `}`))
				}
				rejected.Header.Set("X-Request-Id", "rejected-request")
				rejected.Header.Set("X-Codex-Turn-State", "rejected-state")
				ok := newStreamLineageSSEResponse(streamLineageDoneEvent)
				ok.Header.Set("X-Request-Id", "accepted-request")
				upstream := &httpUpstreamSequenceRecorder{responses: []*http.Response{rejected, ok}}
				svc := newStreamLineageHTTPService(upstream)
				account := newStreamLineageHTTPAccount()
				account.Extra = map[string]any{"openai_passthrough": passthrough}
				c, rec := newStreamLineageTestContext("queue-before-retry")
				defer WrapOpenAIResponsesHeaderWait(c, true)()
				writeEncryptedRetryQueueHeartbeat(t, c)
				body := []byte(`{"model":"gpt-5.1","stream":true,"input":[` + tc.input + "," + history + `]}`)
				res, err := svc.Forward(context.Background(), c, account, body)
				require.NoError(t, err)
				require.Len(t, upstream.bodies, 2)
				require.Equal(t, "resp_stream_lineage_ok", res.ResponseID)
				require.True(t, strings.HasPrefix(rec.Body.String(), ":\n\n"))
				require.NotContains(t, rec.Body.String(), rejectedID)
				require.NotContains(t, rec.Body.String(), "response.failed")
				require.Empty(t, rec.Result().Header.Get("X-Request-Id"))
				require.Empty(t, rec.Header().Get("X-Request-Id"))
				require.Empty(t, rec.Header().Get("X-Codex-Turn-State"))
				_, recorded := svc.openaiCodexTurnStateOrigins.Load(openAICodexTurnStateSeed(c))
				require.False(t, recorded)
				sent := string(upstream.bodies[1])
				require.Contains(t, sent, "continue")
				if tc.name == "tool SSE" {
					require.NotContains(t, sent, "bad-tool-block")
					require.Contains(t, sent, openAIEncryptedToolPlaceholder)
					require.Contains(t, sent, "keep result")
				} else {
					require.NotContains(t, sent, locatorA)
				}
				if strings.HasPrefix(tc.name, "redacted") {
					require.NotContains(t, sent, locatorB)
					require.False(t, svc.getOpenAIWSStateStore().HasAnySessionInvalidEncryptedContent())
				} else {
					require.Contains(t, sent, locatorB)
				}
			})
		}
	}
}

// Delay the upstream body until the test observes the expected downstream flush.
type encryptedRetryWaitBody struct {
	io.Reader
	waitFor <-chan struct{}
}

func (b *encryptedRetryWaitBody) Read(p []byte) (int, error) {
	select {
	case <-b.waitFor:
		return b.Reader.Read(p)
	case <-time.After(5 * time.Second):
		return 0, fmt.Errorf("timed out waiting for downstream flush")
	}
}

func (b *encryptedRetryWaitBody) Close() error { return nil }

type encryptedRetryHeartbeatWriter struct {
	gin.ResponseWriter
	heartbeat chan struct{}
}

func (w *encryptedRetryHeartbeatWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if err == nil && string(p) == ": keepalive\n\n" && w.heartbeat != nil {
		close(w.heartbeat)
		w.heartbeat = nil
	}
	return n, err
}

func TestPassthroughEncryptedRetryCommitsOnlyDeliverableHeaders(t *testing.T) {
	for _, heartbeat := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream_heartbeat=%t", heartbeat), func(t *testing.T) {
			first := newStreamLineageSSEResponse(encryptedSSERetryEvent(encryptedSSERetryFailure))
			first.Header.Set("X-Request-Id", "discarded")
			first.Header.Set("X-Codex-Turn-State", "discarded-state")
			second := newStreamLineageSSEResponse(streamLineageDoneEvent)
			second.Header.Set("X-Request-Id", "winner")
			second.Header.Set("X-Codex-Turn-State", "winner-state")
			upstream := &httpUpstreamSequenceRecorder{responses: []*http.Response{first, second}}
			svc := newStreamLineageHTTPService(upstream)
			account := newStreamLineageHTTPAccount()
			account.Extra = map[string]any{"openai_passthrough": true}
			c, rec := newStreamLineageTestContext("staged-passthrough")
			if heartbeat {
				svc.cfg.Gateway.StreamKeepaliveInterval = 1
				ch := make(chan struct{})
				first.Body = &encryptedRetryWaitBody{Reader: first.Body, waitFor: ch}
				c.Writer = &encryptedRetryHeartbeatWriter{ResponseWriter: c.Writer, heartbeat: ch}
			}
			_, err := svc.Forward(context.Background(), c, account, []byte(streamLineageTestBody))
			require.NoError(t, err)
			require.Len(t, upstream.bodies, 2)
			require.NotContains(t, rec.Body.String(), "rejected-attempt")
			header := rec.Result().Header
			if heartbeat {
				require.True(t, strings.HasPrefix(rec.Body.String(), ": keepalive\n\n"))
				require.Empty(t, header.Get("X-Request-Id"))
				require.Empty(t, header.Get("X-Codex-Turn-State"))
			} else {
				require.Equal(t, "winner", header.Get("X-Request-Id"))
				require.Equal(t, "winner-state", header.Get("X-Codex-Turn-State"))
			}
			_, recorded := svc.openaiCodexTurnStateOrigins.Load(openAICodexTurnStateSeed(c))
			require.Equal(t, !heartbeat, recorded)
		})
	}
}
