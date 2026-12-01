package service

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestOpenAICompactionPlanA_GrayscaleGroupGate(t *testing.T) {
	defer setOpenAICompactionPlanAGroupsForTest("")()

	require.False(t, isOpenAICompactionPlanAEnabled(32))

	restore32 := setOpenAICompactionPlanAGroupsForTest("32, 40")
	require.True(t, isOpenAICompactionPlanAEnabled(32))
	require.True(t, isOpenAICompactionPlanAEnabled(40))
	require.False(t, isOpenAICompactionPlanAEnabled(37))
	require.False(t, isOpenAICompactionPlanAEnabled(0))
	restore32()

	restoreAll := setOpenAICompactionPlanAGroupsForTest("*")
	require.True(t, isOpenAICompactionPlanAEnabled(32))
	require.True(t, isOpenAICompactionPlanAEnabled(37))
	require.True(t, isOpenAICompactionPlanAEnabled(0))
	restoreAll()
}

func TestOpenAICompactionPlanA_PreflightProprietaryC2COnOAuthDegradesImmediately(t *testing.T) {
	defer setOpenAICompactionPlanAGroupsForTest("32")()

	body := []byte(`{
		"model":"gpt-6.2-astra",
		"store":false,
		"input":[
			{"type":"message","role":"developer","content":[{"type":"input_text","text":"system"}]},
			{"type":"compaction","id":"cmp_01a21fb1-476d-7414-a175-6743ef45b934","encrypted_content":"c2c:v1:POxcd3nAkSecretPayload"},
			{"type":"reasoning","id":"rs_1","encrypted_content":"gAAAAABrCiltqTI9xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","summary":[]},
			{"type":"custom_tool_call","id":"ctc_1","call_id":"call_patch_1","name":"apply_patch","input":"*** Begin Patch","encrypted_content":"gAAAAABCustomToolCipherxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},
			{"type":"custom_tool_call_output","call_id":"call_patch_1","output":"ok"},
			{"type":"function_call","call_id":"call_ok","name":"exec_command","arguments":"{}"},
			{"type":"function_call_output","call_id":"call_ok","output":"done"},
			{"type":"function_call_output","call_id":"call_orphan_from_compaction","output":"orphan result text"},
			{"type":"message","role":"user","content":[{"type":"input_text","text":"continue"}]}
		]
	}`)
	oauthAcct := &Account{ID: 267, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	apiKeyAcct := &Account{ID: 9002, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{"base_url": "https://relay-c2c-a.example.com"}}
	svc := &OpenAIGatewayService{}

	// Non-grayscale group 37 stays untouched
	untouched, count, err := svc.prepareOpenAICompactionPlanAPreflight(context.Background(), 37, oauthAcct, body, openAICompactionWire{})
	require.NoError(t, err)
	require.Equal(t, 0, count)
	require.Equal(t, body, untouched)

	// Cold unknown relay may accept the versioned ciphertext.
	untouchedAPI, countAPI, err := svc.prepareOpenAICompactionPlanAPreflight(context.Background(), 32, apiKeyAcct, body, openAICompactionWire{})
	require.NoError(t, err)
	require.Equal(t, 0, countAPI)
	require.Equal(t, body, untouchedAPI)

	// Grayscale group 32 + OAuth account 267 degrades c2c:v1: compaction, strips foreign reasoning + custom_tool_call top-level encrypted_content, and reconciles orphan tool output
	updated, count, err := svc.prepareOpenAICompactionPlanAPreflight(context.Background(), 32, oauthAcct, body, openAICompactionWire{})
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.NotContains(t, string(updated), "c2c:v1:")
	require.NotContains(t, string(updated), "gAAAAABrCiltqTI9xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
	require.NotContains(t, string(updated), "gAAAAABCustomToolCipherxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
	require.Contains(t, string(updated), `"call_id":"call_patch_1"`)
	require.Equal(t, "message", gjson.GetBytes(updated, "input.1.type").String())
	require.Equal(t, "user", gjson.GetBytes(updated, "input.1.role").String())
	require.Contains(t, gjson.GetBytes(updated, "input.1.content.0.text").String(), "compacted")
	require.Contains(t, string(updated), `"call_id":"call_ok"`)
	require.NotContains(t, string(updated), `"call_id":"call_orphan_from_compaction"`)
	require.Contains(t, string(updated), "orphan result text")
}

func TestOpenAICompactionPlanA_ItemIDCompactionRejectionAndLineagePreStrip(t *testing.T) {
	defer setOpenAICompactionPlanAGroupsForTest("32")()

	body := []byte(`{
		"model":"gpt-6.2-astra",
		"store":false,
		"input":[
			{"type":"compaction","id":"cmp_foreign_org_1","encrypted_content":"gAAAAABForeignOrgCompactionxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},
			{"type":"reasoning","id":"rs_foreign_1","encrypted_content":"gAAAAABForeignReasoning1xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","summary":[{"type":"summary_text","text":"thought"}]},
			{"type":"function_call_output","call_id":"call_in_compaction","output":"earlier shell stdout"},
			{"type":"message","role":"user","content":[{"type":"input_text","text":"next step"}]}
		]
	}`)
	rejection := []byte(`{"error":{"code":"invalid_encrypted_content","message":"The encrypted content for item cmp_foreign_org_1 could not be verified. Reason: encrypted content hydration failed: Encrypted content could not be decrypted or parsed.","type":"invalid_request_error","param":null}}`)

	// Disabled for group 40 -> nil
	require.Nil(t, newOpenAIEncryptedAttemptRetryForGroup(40, body, rejection))

	// Enabled for group 32 -> degrades cmp_foreign_org_1 + strips foreign reasoning + reconciles orphan tool output
	retry := newOpenAIEncryptedAttemptRetryForGroup(32, body, rejection)
	require.NotNil(t, retry)
	require.True(t, retry.degradedCompaction)
	require.Equal(t, []string{openAICompactionLineageKey("gAAAAABForeignOrgCompactionxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")}, retry.lineageKeys)
	require.NotContains(t, string(retry.body), "gAAAAABForeignOrgCompactionxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
	require.NotContains(t, string(retry.body), "gAAAAABForeignReasoning1xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
	require.NotContains(t, string(retry.body), `"call_id":"call_in_compaction"`)
	require.Contains(t, string(retry.body), "earlier shell stdout")
	require.Equal(t, "message", gjson.GetBytes(retry.body, "input.0.type").String())

	// Next turn pre-flight lineage strip degrades cmp_foreign_org_1 + reconciles orphan tool output in 0 retries while keeping new reasoning untouched
	nextTurn := []byte(`{
		"model":"gpt-6.2-astra",
		"store":false,
		"input":[
			{"type":"compaction","id":"cmp_foreign_org_1","encrypted_content":"gAAAAABForeignOrgCompactionxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},
			{"type":"function_call_output","call_id":"call_in_compaction","output":"earlier shell stdout"},
			{"type":"reasoning","encrypted_content":"gAAAAABFreshAccount267Reasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","summary":[]},
			{"type":"message","role":"user","content":[{"type":"input_text","text":"turn 2"}]}
		]
	}`)
	preStripped, strippedCount, err := stripOpenAIInvalidEncryptedContentRaw(nextTurn, openAIEncryptedDigestSet(retry.lineageKeys))
	require.NoError(t, err)
	require.Equal(t, 1, strippedCount)
	require.NotContains(t, string(preStripped), "gAAAAABForeignOrgCompactionxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
	require.NotContains(t, string(preStripped), `"call_id":"call_in_compaction"`)
	require.Contains(t, string(preStripped), "earlier shell stdout")
	require.Contains(t, string(preStripped), "gAAAAABFreshAccount267Reasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
}

func TestOpenAICompactionPlanA_TwoStageRedactedCompactionRecovery(t *testing.T) {
	defer setOpenAICompactionPlanAGroupsForTest("32")()

	body := []byte(`{
		"model":"gpt-6.2-astra",
		"store":false,
		"input":[
			{"type":"compaction","id":"cmp_19","encrypted_content":"c2c:v1:POxcd3nAkRelayCompaction"},
			{"type":"reasoning","encrypted_content":"gAAAAABRelayReasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","summary":[]},
			{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}
		]
	}`)
	redactedRejection := []byte(`{"error":{"code":"invalid_encrypted_content","message":"Upstream encrypted content error (details redacted)","type":"invalid_request_error"}}`)

	// Stage 1: strips optional reasoning first, preserving compaction in case compaction is valid on this relay
	stage1 := newOpenAIEncryptedAttemptRetryForGroup(32, body, redactedRejection)
	require.NotNil(t, stage1)
	require.False(t, stage1.degradedCompaction)
	require.Contains(t, string(stage1.body), "c2c:v1:POxcd3nAkRelayCompaction")
	require.NotContains(t, string(stage1.body), "gAAAAABRelayReasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")

	// Stage 2: when stage1.body is STILL rejected with redacted error (exact fecc4637 000006->000007 flow), degrades compaction and records cmp lineage key
	stage2 := newOpenAIEncryptedAttemptRetryForGroup(32, stage1.body, redactedRejection)
	require.NotNil(t, stage2)
	require.True(t, stage2.degradedCompaction)
	require.Equal(t, []string{openAICompactionLineageKey("c2c:v1:POxcd3nAkRelayCompaction")}, stage2.lineageKeys)
	require.NotContains(t, string(stage2.body), "c2c:v1:POxcd3nAkRelayCompaction")
	require.True(t, json.Valid(stage2.body))
}

func TestOpenAICompactionPlanA_PriorityStickyRebalanceGuardAndCustomToolSticky(t *testing.T) {
	defer setOpenAICompactionPlanAGroupsForTest("32")()

	bodyWithCustomToolEnc := []byte(`{"model":"gpt-6.2-astra","input":[{"type":"custom_tool_call","call_id":"c1","name":"apply_patch","encrypted_content":"gAAAAABCustomToolxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}]}`)
	gid32 := int64(32)
	gid37 := int64(37)
	require.True(t, OpenAIEncryptedReasoningAffinity(WithOpenAIEncryptedReasoningAffinityForGroup(context.Background(), &gid32, bodyWithCustomToolEnc)))
	require.False(t, OpenAIEncryptedReasoningAffinity(WithOpenAIEncryptedReasoningAffinityForGroup(context.Background(), &gid37, bodyWithCustomToolEnc)))
	require.False(t, OpenAIEncryptedReasoningAffinity(WithOpenAIEncryptedReasoningAffinity(context.Background(), bodyWithCustomToolEnc)))

	cfg := DefaultPrioritySchedulingConfig()
	cfg.Enabled = true
	g32 := int64(32)
	g37 := int64(37)
	accounts := []Account{
		{ID: 9001, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 30, GroupIDs: []int64{3, 5, 32, 37, 40}},
		{ID: 267, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 20, GroupIDs: []int64{32, 37}},
	}
	gateway := priorityGateway(cfg, &priorityReaderStub{})
	gateway.accountRepo = schedulerTestOpenAIAccountRepo{accounts: accounts}
	gateway.cache = &schedulerTestGatewayCache{sessionBindings: map[string]int64{"openai:enc-sess": 252}}
	gateway.concurrencyService = NewConcurrencyService(schedulerTestConcurrencyCache{loadMap: map[int64]*AccountLoadInfo{252: {AccountID: 9001, CurrentConcurrency: 18}, 267: {AccountID: 267}}})
	scheduler := &defaultOpenAIAccountScheduler{service: gateway, stats: newOpenAIAccountRuntimeStats()}

	req32 := OpenAIAccountScheduleRequest{EncryptedReasoning: true, Platform: PlatformOpenAI, GroupID: &g32, SessionHash: "enc-sess", StickyAccountID: 9001, UseUpstreamTokenCost: true}
	require.False(t, scheduler.shouldRebalancePrioritySticky(context.Background(), req32, &accounts[0]))

	req37 := OpenAIAccountScheduleRequest{EncryptedReasoning: true, Platform: PlatformOpenAI, GroupID: &g37, SessionHash: "enc-sess", StickyAccountID: 9001, UseUpstreamTokenCost: true}
	require.True(t, scheduler.shouldRebalancePrioritySticky(context.Background(), req37, &accounts[0]))
}

func TestOpenAICompactionPlanA_ForwardEndToEndOAuthPreflightAndTwoStagePassthrough(t *testing.T) {
	defer setOpenAICompactionPlanAGroupsForTest("32")()

	successSSE := encryptedSSERetryEvent(`{"type":"response.completed","response":{"id":"resp_ok","status":"completed","usage":{"input_tokens":10,"output_tokens":2}}}`)
	redacted400 := func() *http.Response {
		r := newStreamLineageSSEResponse(`{"error":{"code":"invalid_encrypted_content","message":"Upstream encrypted content error (details redacted)","type":"invalid_request_error"}}`)
		r.StatusCode = http.StatusBadRequest
		r.Header.Set("Content-Type", "application/json")
		return r
	}
	g32 := int64(32)
	apiKey32 := &APIKey{ID: 2, UserID: 2, GroupID: &g32, Group: &Group{ID: 32, Platform: PlatformOpenAI, Status: StatusActive}}

	// Part A: Official OAuth account 267 receives c2c:v1: compaction -> degraded pre-flight -> 1 upstream call (zero 400s!)
	oauthUpstream := &httpUpstreamSequenceRecorder{responses: []*http.Response{
		newStreamLineageSSEResponse(successSSE),
	}}
	oauthSvc := newStreamLineageHTTPService(oauthUpstream)
	oauthAcct := newStreamLineageHTTPAccount()
	oauthAcct.ID = 267
	oauthAcct.GroupIDs = []int64{32}
	oauthAcct.Type = AccountTypeOAuth
	oauthAcct.Credentials["access_token"] = "synthetic-oauth-token"
	feccBody := []byte(`{"model":"gpt-6.2-astra","stream":true,"store":false,"instructions":"sys","input":[{"type":"compaction","id":"cmp_19","encrypted_content":"c2c:v1:POxcd3nAk"},{"type":"reasoning","encrypted_content":"gAAAAABForeignReasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","summary":[]},{"role":"user","content":"continue"}]}`)
	canonical := append([]byte(nil), feccBody...)
	cOAuth, recOAuth := newStreamLineageTestContext("sess-oauth-fecc4637")
	cOAuth.Set("api_key", apiKey32)
	resOAuth, errOAuth := oauthSvc.Forward(context.Background(), cOAuth, oauthAcct, feccBody)
	require.NoError(t, errOAuth)
	require.NotNil(t, resOAuth)
	require.Equal(t, canonical, feccBody, "canonical body must remain immutable")
	require.Equal(t, 1, oauthUpstream.callCount)
	require.NotContains(t, string(oauthUpstream.bodies[0]), "c2c:v1:")
	require.NotContains(t, string(oauthUpstream.bodies[0]), "gAAAAABForeignReasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
	require.Contains(t, recOAuth.Body.String(), "resp_ok")

	// Part B: Secondary Sub2API passthrough account 154 hits 2x redacted 400 (Stage 1 strips reasoning -> Stage 2 degrades compaction -> 200 OK on call #3), then Turn 2 succeeds in 1 call (#4)!
	passUpstream := &httpUpstreamSequenceRecorder{responses: []*http.Response{
		redacted400(),
		redacted400(),
		newStreamLineageSSEResponse(successSSE),
		newStreamLineageSSEResponse(successSSE),
	}}
	passSvc := newStreamLineageHTTPService(passUpstream)
	passAcct := newStreamLineageHTTPAccount()
	passAcct.ID = 154
	passAcct.GroupIDs = []int64{32}
	passAcct.Type = AccountTypeAPIKey
	passAcct.Credentials["api_key"] = "sk-synthetic"
	passAcct.Credentials["base_url"] = "https://relay-c2c-b.example.com"
	passAcct.Credentials["responses_passthrough"] = true

	cPass1, recPass1 := newStreamLineageTestContext("sess-pass-fecc4637")
	cPass1.Set("api_key", apiKey32)
	resPass1, errPass1 := passSvc.Forward(context.Background(), cPass1, passAcct, feccBody)
	require.NoError(t, errPass1)
	require.NotNil(t, resPass1)
	require.Equal(t, 3, passUpstream.callCount)
	require.Contains(t, string(passUpstream.bodies[0]), "c2c:v1:POxcd3nAk")
	require.Contains(t, string(passUpstream.bodies[0]), "gAAAAABForeignReasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
	require.Contains(t, string(passUpstream.bodies[1]), "c2c:v1:POxcd3nAk")
	require.NotContains(t, string(passUpstream.bodies[1]), "gAAAAABForeignReasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
	require.NotContains(t, string(passUpstream.bodies[2]), "c2c:v1:POxcd3nAk")
	require.Contains(t, recPass1.Body.String(), "resp_ok")

	// Turn 2 on same session: cmp_19 is pre-degraded before call #4 (zero retries!)
	turn2Body := []byte(`{"model":"gpt-6.2-astra","stream":true,"store":false,"instructions":"sys","input":[{"type":"compaction","id":"cmp_19","encrypted_content":"c2c:v1:POxcd3nAk"},{"role":"user","content":"turn 2"}]}`)
	cPass2, recPass2 := newStreamLineageTestContext("sess-pass-fecc4637")
	cPass2.Set("api_key", apiKey32)
	resPass2, errPass2 := passSvc.Forward(context.Background(), cPass2, passAcct, turn2Body)
	require.NoError(t, errPass2)
	require.NotNil(t, resPass2)
	require.Equal(t, 4, passUpstream.callCount)
	require.NotContains(t, string(passUpstream.bodies[3]), "c2c:v1:POxcd3nAk")
	require.Contains(t, recPass2.Body.String(), "resp_ok")
}

func TestOpenAICompactionPlanA_PassthroughRealtimeSSERecoveryAndNoSentinelLeak(t *testing.T) {
	defer setOpenAICompactionPlanAGroupsForTest("32")()

	successSSE := encryptedSSERetryEvent(`{"type":"response.completed","response":{"id":"resp_sse_ok","status":"completed","usage":{"input_tokens":8,"output_tokens":2}}}`)
	redactedSSE := "event: response.failed\n" + encryptedSSERetryEvent(`{"type":"response.failed","response":{"id":"resp_fail","status":"failed","error":{"code":"invalid_encrypted_content","message":"Upstream encrypted content error (details redacted)","type":"invalid_request_error"}}}`)
	nonCompactionToolFailSSE := "event: response.failed\n" + encryptedSSERetryEvent(`{"type":"response.failed","response":{"id":"resp_fail_2","status":"failed","error":{"code":"invalid_encrypted_content","message":"Encrypted function output content could not be decrypted or decoded.","type":"invalid_request_error"}}}`)

	g32 := int64(32)
	apiKey32 := &APIKey{ID: 2, UserID: 2, GroupID: &g32, Group: &Group{ID: 32, Platform: PlatformOpenAI, Status: StatusActive}}

	// Case 1: Passthrough real-time SSE 2-stage redacted compaction recovery -> 200 OK on call #3
	passUpstream := &httpUpstreamSequenceRecorder{responses: []*http.Response{
		newStreamLineageSSEResponse(redactedSSE),
		newStreamLineageSSEResponse(redactedSSE),
		newStreamLineageSSEResponse(successSSE),
	}}
	passSvc := newStreamLineageHTTPService(passUpstream)
	passAcct := newStreamLineageHTTPAccount()
	passAcct.ID = 142
	passAcct.GroupIDs = []int64{32}
	passAcct.Type = AccountTypeAPIKey
	passAcct.Credentials["api_key"] = "sk-relay"
	passAcct.Credentials["base_url"] = "https://relay-c2c-b.example.com"
	passAcct.Credentials["responses_passthrough"] = true

	body := []byte(`{"model":"gpt-6.2-astra","stream":true,"store":false,"instructions":"sys","input":[{"type":"compaction","id":"cmp_sse","encrypted_content":"c2c:v1:SSECompaction"},{"type":"reasoning","encrypted_content":"gAAAAABSSEForeignReasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","summary":[]},{"role":"user","content":"go"}]}`)
	c1, rec1 := newStreamLineageTestContext("sess-pass-sse-2stage")
	c1.Set("api_key", apiKey32)
	res1, err1 := passSvc.Forward(context.Background(), c1, passAcct, body)
	require.NoError(t, err1)
	require.NotNil(t, res1)
	require.Equal(t, 3, passUpstream.callCount)
	require.Contains(t, rec1.Body.String(), "resp_sse_ok")

	// Case 2: Stage 1 strips reasoning, then Stage 2 receives a non-compaction SSE tool error -> MUST NOT leak *openAIEncryptedAttemptRetry sentinel!
	bodyWithToolPart := []byte(`{"model":"gpt-6.2-astra","stream":true,"store":false,"instructions":"sys","input":[{"type":"reasoning","encrypted_content":"gAAAAABOnlyReasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","summary":[]},{"type":"function_call","call_id":"c1","name":"fn","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":[{"type":"encrypted_content","encrypted_content":"gAAAAABToolPartxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}]},{"role":"user","content":"go"}]}`)
	stage2RejectUpstream := &httpUpstreamSequenceRecorder{responses: []*http.Response{
		newStreamLineageSSEResponse("event: response.failed\n" + encryptedSSERetryEvent(`{"type":"response.failed","response":{"id":"r1","status":"failed","error":{"code":"invalid_encrypted_content","message":"The encrypted content gAAA...ning could not be verified.","type":"invalid_request_error"}}}`)),
		newStreamLineageSSEResponse(nonCompactionToolFailSSE),
	}}
	stage2Svc := newStreamLineageHTTPService(stage2RejectUpstream)
	c2, rec2 := newStreamLineageTestContext("sess-pass-sse-nosentinel")
	c2.Set("api_key", apiKey32)
	_, err2 := stage2Svc.Forward(context.Background(), c2, passAcct, bodyWithToolPart)
	require.Error(t, err2)
	var leakedRetry *openAIEncryptedAttemptRetry
	require.NotErrorAs(t, err2, &leakedRetry, "must never leak internal *openAIEncryptedAttemptRetry sentinel")
	require.Contains(t, rec2.Body.String(), "response.failed")
}

func TestOpenAICompactionPlanA_ReplayIncrementalPreservesToolOutputAndDisabledGroupFiltersCmpKeys(t *testing.T) {
	rawItems := []json.RawMessage{
		json.RawMessage(`{"type":"compaction","id":"cmp_1","encrypted_content":"gAAAAABReplayCmpxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}`),
		json.RawMessage(`{"type":"function_call_output","call_id":"call_from_prev_resp","output":"incremental tool result"}`),
	}
	invalid := openAIEncryptedDigestSet([]string{openAICompactionLineageKey("gAAAAABReplayCmpxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")})

	// Incremental continuation slice (standaloneHistory=false): degrades compaction WITHOUT touching incremental function_call_output!
	incOut, incCount := stripOpenAIInvalidEncryptedContentFromReplayItemsWithOrphans(rawItems, invalid, false)
	require.Equal(t, 1, incCount)
	require.Equal(t, "function_call_output", gjson.GetBytes(incOut[1], "type").String())
	require.Equal(t, "call_from_prev_resp", gjson.GetBytes(incOut[1], "call_id").String())

	// Standalone full replay slice (standaloneHistory=true): reconciles orphan function_call_output into user message!
	fullOut, fullCount := stripOpenAIInvalidEncryptedContentFromReplayItemsWithOrphans(rawItems, invalid, true)
	require.Equal(t, 1, fullCount)
	require.Equal(t, "message", gjson.GetBytes(fullOut[1], "type").String())
	require.Contains(t, string(fullOut[1]), "incremental tool result")

	// Dynamic grayscale disable: filterOpenAIPlanALineageDigests drops cmp:/top: keys when group is disabled, preserving V14 reasoning digests
	restore := setOpenAICompactionPlanAGroupsForTest("")
	defer restore()
	mixed := openAIEncryptedDigestSet([]string{
		openAICompactionLineageKey("gAAAAABReplayCmpxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"),
		openAITopEncryptedLineageKey("gAAAAABTopxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"),
		openAIEncryptedContentDigest("gAAAAABV14Reasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"),
	})
	filtered := filterOpenAIPlanALineageDigests(32, mixed)
	require.Len(t, filtered, 1)
	_, hasV14 := filtered[openAIEncryptedContentDigest("gAAAAABV14Reasoningxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")]
	require.True(t, hasV14)
}

func TestOpenAICompactionPlanA_WSReplayStandaloneTrackingAcrossStrictStateAndBridgeReset(t *testing.T) {
	// Simulate Native WS Turn 1 with previous_response_id: builds replay, builds strictState, frees lastTurnPayload = nil
	nestedTurnPayload := []byte(`{"type":"response.create","response":{"model":"gpt-6.2-astra","previous_response_id":"resp_nested"}}`)
	require.True(t, openAIWSRawHasPreviousResponseID(nestedTurnPayload))

	turn1Payload := []byte(`{"type":"response.create","model":"gpt-6.2-astra","previous_response_id":"resp_ext_1","input":[{"type":"compaction","id":"cmp_ws","encrypted_content":"gAAAAABWSCmpxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},{"type":"function_call_output","call_id":"call_from_ext_1","output":"keep me intact"}]}`)
	turn1HasPrev := openAIWSRawHasPreviousResponseID(turn1Payload)
	require.True(t, turn1HasPrev)

	curReplay, curExists, err := buildOpenAIWSReplayInputSequence(nil, false, turn1Payload, turn1HasPrev)
	require.NoError(t, err)
	require.True(t, curExists)
	curStandalone := nextOpenAIWSReplayStandalone(false, false, curExists, turn1HasPrev, turn1HasPrev)
	require.False(t, curStandalone)

	strictState, strictErr := buildOpenAIWSIngressPreviousTurnStrictState(turn1Payload)
	require.NoError(t, strictErr)
	require.NotNil(t, strictState)
	lastTurnPayload := []byte(nil) // freed after strictState built
	_ = lastTurnPayload
	lastTurnReplayInput := curReplay
	lastTurnReplayInputStandalone := curStandalone

	// Turn 2 hits cmp_ws in lineage -> lastTurnReplayInputStandalone is false, so function_call_output & call_id MUST be preserved!
	invalid := openAIEncryptedDigestSet([]string{openAICompactionLineageKey("gAAAAABWSCmpxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")})
	updatedReplay, stripped := stripOpenAIInvalidEncryptedContentFromReplayItemsWithOrphans(lastTurnReplayInput, invalid, lastTurnReplayInputStandalone)
	require.Equal(t, 1, stripped)
	require.Equal(t, "message", gjson.GetBytes(updatedReplay[0], "type").String())
	require.Equal(t, "function_call_output", gjson.GetBytes(updatedReplay[1], "type").String())
	require.Equal(t, "call_from_ext_1", gjson.GetBytes(updatedReplay[1], "call_id").String())

	// Simulate Bridge P2: Turn 1 was incremental (standalone=false), Turn 2 resets to full standalone history (needsBridgeReplay=false, hasPrev=false) -> standalone becomes true!
	bridgeStandaloneT1 := nextOpenAIWSReplayStandalone(false, false, true, true, true)
	require.False(t, bridgeStandaloneT1)
	bridgeStandaloneT2 := nextOpenAIWSReplayStandalone(true, bridgeStandaloneT1, true, false, false)
	require.True(t, bridgeStandaloneT2)
	// Follow-up incremental Turn 3 (needsBridgeReplay=true, hasPrev=true) inherits standalone=true from Turn 2!
	bridgeStandaloneT3 := nextOpenAIWSReplayStandalone(true, bridgeStandaloneT2, true, true, true)
	require.True(t, bridgeStandaloneT3)
}

func TestPrepareOpenAIWSHTTPBridgeNormalizesAmbientBrowserContext(t *testing.T) {
	payload := []byte(`{"type":"response.create","model":"gpt-5.1","input":[{"type":"message","role":"user","content":"hi"},{"type":"function_call_output","id":"fco_1","namespace":"agent","name":"browser_tabs","output":"\n<in-app-browser-context source=\"ambient-ui-state\">\n1 tab\n</in-app-browser-context>\n"}]}`)
	apiKeyAcc := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	got, err := prepareOpenAIWSHTTPBridgeBody(apiKeyAcc, payload)
	require.NoError(t, err)
	require.Equal(t, "message", gjson.GetBytes(got, "input.1.type").String())
	require.Equal(t, "user", gjson.GetBytes(got, "input.1.role").String())
	require.Contains(t, gjson.GetBytes(got, "input.1.content.0.text").String(), "in-app-browser-context")
}

func TestOpenAICompactionPlanA_MixedProprietaryAndNativeCompactionPreservesNative(t *testing.T) {
	defer setOpenAICompactionPlanAGroupsForTest("32")()

	body := []byte(`{
		"model":"gpt-6.2-astra",
		"input":[
			{"type":"compaction","id":"cmp_prop","encrypted_content":"c2c:v1:ProprietaryRelayBlob"},
			{"type":"compaction","id":"cmp_native","encrypted_content":"gAAAAABValidNativeOpenAICheckpointxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},
			{"type":"message","role":"user","content":[{"type":"input_text","text":"continue"}]}
		]
	}`)
	oauthAcct := &Account{ID: 267, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	svc := &OpenAIGatewayService{}
	updated, count, err := svc.prepareOpenAICompactionPlanAPreflight(context.Background(), 32, oauthAcct, body, openAICompactionWire{})
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.NotContains(t, string(updated), "c2c:v1:ProprietaryRelayBlob")
	require.Contains(t, string(updated), "gAAAAABValidNativeOpenAICheckpointxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", "valid native compaction checkpoint must not be collateral-degraded")

	twoNative := []byte(`{
		"model":"gpt-6.2-astra",
		"input":[
			{"type":"compaction","id":"cmp_n1","encrypted_content":"gAAAAABNative1xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},
			{"type":"compaction","id":"cmp_n2","encrypted_content":"gAAAAABNative2xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},
			{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}
		]
	}`)
	redacted := []byte(`{"error":{"code":"invalid_encrypted_content","message":"Upstream encrypted content error (details redacted)","type":"invalid_request_error"}}`)
	retry := newOpenAIEncryptedAttemptRetryForGroup(32, twoNative, redacted)
	require.NotNil(t, retry)
	require.True(t, retry.degradedCompaction)
	require.Empty(t, retry.lineageKeys, "ambiguous multi-compaction redacted fallback must not persist unverified digests")
	require.NotContains(t, string(retry.body), "gAAAAABNative1xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
	require.NotContains(t, string(retry.body), "gAAAAABNative2xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
}

func TestOpenAICompactionPlanA_MixedProprietaryAndNativeUnlocatedRecoverySkipsAmbiguousLineage(t *testing.T) {
	t.Setenv("OPENAI_COMPACTION_PLAN_A_GROUPS", "32")
	body := []byte(`{
		"model": "gpt-5.4",
		"input": [
			{"type":"compaction","id":"cmp_prop","encrypted_content":"c2c:v1:propblob","summary":[{"type":"summary_text","text":"prop summary"}]},
			{"type":"compaction","id":"cmp_nat","encrypted_content":"gAAAAABnativeblobxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},
			{"type":"message","role":"user","content":"hello"}
		]
	}`)
	unlocatedRejection := []byte(`{"error":{"code":"invalid_encrypted_content","message":"The encrypted content could not be verified."}}`)

	// Stage 1: strips proprietary c2c:v1:, preserves native gAAAAAB, and MUST NOT persist ambiguous lineageKeys!
	retry1 := newOpenAIEncryptedAttemptRetryForGroup(32, body, unlocatedRejection)
	require.NotNil(t, retry1)
	require.True(t, retry1.degradedCompaction)
	require.Empty(t, retry1.lineageKeys)
	require.NotContains(t, string(retry1.body), "c2c:v1:propblob")
	require.Contains(t, string(retry1.body), "prop summary")
	require.Contains(t, string(retry1.body), "gAAAAABnativeblobxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")

	// Stage 2: if the remaining single native compaction also fails unlocated, it is now unambiguous (1 left) and stripped.
	retry2 := newOpenAIEncryptedAttemptRetryForGroup(32, retry1.body, unlocatedRejection)
	require.NotNil(t, retry2)
	require.True(t, retry2.degradedCompaction)
	require.Len(t, retry2.lineageKeys, 1)
	require.NotContains(t, string(retry2.body), "gAAAAABnativeblobxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
}

func TestPrepareOpenAIWSHTTPBridgeSessionBody_RejectsDuplicateJSONKeys(t *testing.T) {
	dupPayload := []byte(`{
		"type": "response.create",
		"model": "gpt-6.1-sol",
		"input": [
			{"type":"function_call_output","call_id":"call_real","call_id":"","namespace":"agent","name":"ide_context","output":"# Context from my IDE setup:\n\n## File: a.go"}
		]
	}`)
	acct := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	out, err := prepareOpenAIWSHTTPBridgeSessionBody(acct, dupPayload, false)
	require.NoError(t, err)
	// Duplicate-key payload must NOT have its folded item promoted to role:"user"
	require.Contains(t, string(out), `"function_call_output"`)
	require.NotContains(t, string(out), `"role":"user"`)
}

func TestPrepareOpenAIWSHTTPBridgeSessionBodyWithContext_DisallowsReencodedDuplicateFrame(t *testing.T) {
	// Simulates a WS frame whose duplicate keys were already folded by an earlier
	// map mutation (such as codexBridgeEnabled), while rawHasUniqueJSONMembers=false
	// was recorded at parseClientPayload entry.
	reencodedCleanBytes := []byte(`{
		"type": "response.create",
		"model": "gpt-6.1-sol",
		"input": [
			{"type":"function_call_output","call_id":"","namespace":"agent","name":"ide_context","output":"# Context from my IDE setup:\n\n## File: a.go"}
		]
	}`)
	ctx := withOpenAIWSFrameUniqueMembers(context.Background(), false)
	acct := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	out, err := prepareOpenAIWSHTTPBridgeSessionBodyWithContext(ctx, acct, reencodedCleanBytes, false)
	require.NoError(t, err)
	require.Contains(t, string(out), `"function_call_output"`)
	require.NotContains(t, string(out), `"role":"user"`)
}

func TestNewOpenAIUpstreamFailoverError_MarksAttemptOutputGenerated(t *testing.T) {
	withUsage := []byte(`{"type":"error","error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"too many requests"},"usage":{"input_tokens":10,"output_tokens":3}}`)
	fe := newOpenAIUpstreamFailoverError(429, nil, withUsage, "too many requests", false)
	require.NotNil(t, fe)
	require.True(t, fe.AttemptOutputGenerated)

	withoutUsage := []byte(`{"type":"error","error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"too many requests"},"usage":{"input_tokens":10,"output_tokens":0}}`)
	feZero := newOpenAIUpstreamFailoverError(429, nil, withoutUsage, "too many requests", false)
	require.NotNil(t, feZero)
	require.False(t, feZero.AttemptOutputGenerated)
}
