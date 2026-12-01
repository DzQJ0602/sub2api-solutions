package service

import (
	"context"
	"encoding/json"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func simulationAccount() *Account {
	return &Account{ID: 1001, Platform: PlatformOpenAI, Extra: map[string]any{OpenAISimulateCacheCreationExtraKey: true}}
}

func TestOpenAISimulatedCacheCreationRecordUsage(t *testing.T) {
	repo := &openAIRecordUsageLogRepoStub{inserted: true}
	s := newOpenAIRecordUsageServiceForTest(repo, &openAIRecordUsageUserRepoStub{}, &openAIRecordUsageSubRepoStub{}, nil)
	a := simulationAccount()
	// Supply a pricing card with positive cache-write pricing through the group resolver used by settlement.
	price, write := 2e-6, 2.5e-6
	key := &APIKey{ID: 1, Group: &Group{ID: 1, ModelPricing: []ChannelModelPricing{{Models: []string{"gpt-6.2-sol"}, BillingMode: BillingModeToken, InputPrice: &price, CacheWritePrice: &write}}}}
	s.resolver = NewModelPricingResolver(nil, s.billingService)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Set("api_key", key)
	raw := []byte(`{"model":"gpt-6.2-sol","usage":{"input_tokens":100,"output_tokens":20,"total_tokens":120,"input_tokens_details":{"cached_tokens":12}}}`)
	for _, model := range []string{"gpt-5.4-mini", "gpt-5.4-nano", "unpriced-xyz"} {
		_, changed := s.simulateUsage(nil, c, a, raw, model)
		require.False(t, changed, model)
	}
	b, changed := s.simulateUsage(nil, c, a, raw)
	require.True(t, changed)
	want := OpenAISimulatedCacheCreationMeta{Simulated: true, KeepInputTokens: 3, SimulatedCacheWriteTokens: 85, UpstreamInputTokens: 100, UpstreamCachedTokens: 12}
	u, ok := extractOpenAIUsageFromJSONBytes(b)
	require.True(t, ok)
	require.Equal(t, want, u.SimulatedCacheCreation)
	populateOpenAIUsageFromResponseJSON(b, &u)
	require.Equal(t, want, u.SimulatedCacheCreation)
	require.Equal(t, 85, u.CacheCreationInputTokens)
	require.EqualValues(t, 120, gjson.GetBytes(b, "usage.total_tokens").Int())
	sink, cleanup := captureStructuredLog(t)
	defer cleanup()
	require.NoError(t, s.RecordUsage(context.Background(), &OpenAIRecordUsageInput{Result: &OpenAIForwardResult{RequestID: "sim-test", Model: "gpt-6.2-sol", Usage: u}, APIKey: key, User: &User{ID: 2}, Account: a}))
	log := repo.lastLog
	require.NotNil(t, log)
	require.Equal(t, 3, log.InputTokens)
	require.Equal(t, 85, log.CacheCreationTokens)
	require.Equal(t, 12, log.CacheReadTokens)
	require.Zero(t, log.CacheCreation5mTokens)
	require.Zero(t, log.CacheCreation1hTokens)
	require.InDelta(t, 85*2.5e-6, log.CacheCreationCost, 1e-12)
	require.True(t, sink.ContainsMessage("openai_usage.cache_creation_simulated"))
	for _, f := range []string{"upstream_input_tokens", "upstream_cached_tokens", "upstream_cache_write_tokens", "keep_input_tokens", "simulated_cache_write_tokens", "billed_input_tokens", "cache_creation_cost"} {
		require.True(t, sink.ContainsField(f), f)
	}
}
func TestOpenAISimulatedCacheCreationWire(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want int
	}{
		{`{"response":{"usage":{"input_tokens":10,"output_tokens":1}}}`, 7},
		{`{"usage":{"prompt_tokens":10,"completion_tokens":1}}`, 7},
		{`{"usage":{"input_tokens":10,"input_tokens_details":{"image_tokens":3,"cached_tokens":2,"cached_tokens_details":{"image_tokens":1}}}}`, 3},
		{`{"response":{"tool_usage":{"image_gen":{"input_tokens_details":{"image_tokens":3}}},"usage":{"input_tokens":10}}}`, 4},
		{`{"usage":{"input_tokens":3}}`, 0},
		{`{"usage":{"input_tokens":50,"input_tokens_details":{"cache_write_tokens":1}}}`, 0},
		{`{"usage":{"input_tokens":50,"cache_creation":{"ephemeral_1h_input_tokens":8}}}`, 0},
		{`{"type":"error","usage":{"input_tokens":50}}`, 0},
		{`{"status":"failed","usage":{"input_tokens":50}}`, 0},
		{`{"response":{"status":"failed","usage":{"input_tokens":50}}}`, 0},
		{`{"type":"response.failed","usage":{"input_tokens":50}}`, 0},
		{`{"type":"response.output_text.delta","delta":"hello"}`, 0},
	} {
		input := "input_tokens"
		apply := applyOpenAISimulatedCacheCreationToResponsesPayload
		if gjson.Get(tc.raw, "usage.prompt_tokens").Exists() {
			input = "prompt_tokens"
			apply = applyOpenAISimulatedCacheCreationToChatPayload
		}
		b, ok := apply([]byte(tc.raw), 3)
		require.Equal(t, tc.want > 0, ok, tc.raw)
		if !ok {
			require.Equal(t, tc.raw, string(b))
			continue
		}
		u := gjson.GetBytes(b, "response.usage")
		if !u.Exists() {
			u = gjson.GetBytes(b, "usage")
		}
		require.EqualValues(t, tc.want, u.Get(input+"_details.cache_write_tokens").Int())
		require.True(t, u.Get(input+"_details.cached_tokens").Exists())
		require.False(t, u.Get("cache_creation").Exists())
		again, changed := apply(b, 3)
		require.False(t, changed)
		require.Equal(t, b, again)
	}
}
func TestOpenAISimulatedCacheCreationCompatibility(t *testing.T) {
	u := &apicompat.ResponsesUsage{InputTokens: 20, OutputTokens: 5, TotalTokens: 25}
	require.True(t, applyOpenAISimulatedCacheCreationToResponsesUsageStruct(u, 3))
	require.False(t, applyOpenAISimulatedCacheCreationToResponsesUsageStruct(u, 3))
	r := &apicompat.ResponsesResponse{Usage: u}
	chat := apicompat.ResponsesToChatCompletions(r, "gpt-6.2-sol")
	anth := apicompat.ResponsesToAnthropic(r, "gpt-6.2-sol")
	require.Equal(t, 3, anth.Usage.InputTokens)
	reverse := apicompat.ChatUsageToResponsesUsage(chat.Usage)
	require.Equal(t, 17, reverse.CacheCreationInputTokens)
	for _, usage := range []any{u, chat.Usage, reverse, anth.Usage, apicompat.ChatCompletionsResponseToAnthropic(chat, "gpt-6.2-sol").Usage} {
		b, err := json.Marshal(usage)
		require.NoError(t, err)
		require.JSONEq(t, `{"simulated":true,"keep_input_tokens":3,"simulated_cache_write_tokens":17,"upstream_input_tokens":20,"upstream_cached_tokens":0,"upstream_cache_write_tokens":0}`, gjson.GetBytes(b, "sub2api_cache_creation_simulation").Raw)
		if gjson.GetBytes(b, "prompt_tokens").Exists() {
			require.True(t, gjson.GetBytes(b, "prompt_tokens_details.cached_tokens").Exists())
		}
	}
	require.Equal(t, *u.Sub2APICacheCreationSimulation, copyOpenAIUsageFromResponsesUsage(u).SimulatedCacheCreation)
}
func TestOpenAISimulatedCacheCreationAdmin(t *testing.T) {
	a := simulationAccount()
	k := OpenAISimulateCacheCreationKeepInputExtraKey
	require.Equal(t, 3, a.OpenAISimulateCacheCreationKeepInput())
	for _, v := range []any{int(0), int64(1024), float64(4)} {
		a.Extra[k] = v
		out, err := NormalizeCacheSimulationExtra(a.Extra)
		require.NoError(t, err)
		require.Equal(t, a.OpenAISimulateCacheCreationKeepInput(), out[k])
	}
	for _, v := range []any{-1, 1025, 2.5, "3", false, nil} {
		a.Extra[k] = v
		_, err := NormalizeCacheSimulationExtra(a.Extra)
		require.Error(t, err)
		require.Equal(t, 3, a.OpenAISimulateCacheCreationKeepInput())
	}
	a.Extra[k] = 7
	input := &UpdateAccountInput{Extra: map[string]any{"example": true}}
	out, err := normalizeOpenAISimulateCacheCreationUpdateExtra(a, input, input.Extra)
	require.NoError(t, err)
	require.Equal(t, true, out[OpenAISimulateCacheCreationExtraKey])
	require.Equal(t, 7, out[k])
	_, err = NormalizeCacheSimulationExtra(map[string]any{OpenAISimulateCacheCreationExtraKey: "true"})
	require.Error(t, err)
	for _, account := range []*Account{nil, {}, {Platform: PlatformOpenAI}, {Platform: PlatformAnthropic, Extra: a.Extra}} {
		require.False(t, account.IsOpenAISimulateCacheCreationEnabled())
	}
}

func TestOpenAISimulatedCacheCreationCustomerResponses(t *testing.T) {
	cfg := &config.Config{}
	svc := &OpenAIGatewayService{cfg: cfg, billingService: NewBillingService(cfg, nil), responseHeaderFilter: compileResponseHeaderFilter(cfg)}
	model := "gpt-6.1-sol"
	stream := "data: " + `{"type":"response.completed","response":{"id":"resp_sim","model":"gpt-6.1-sol","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":25,"output_tokens":1,"total_tokens":26}}}` + "\n\n"
	for _, endpoint := range []string{"/v1/messages", "/v1/chat/completions", "/v1/responses"} {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest("POST", endpoint, nil)
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(stream))}
		a := simulationAccount()
		var u OpenAIUsage
		switch endpoint {
		case "/v1/messages":
			r, err := svc.handleAnthropicBufferedStreamingResponse(resp, c, a, model, model, model, time.Now())
			require.NoError(t, err)
			u = r.Usage
		case "/v1/chat/completions":
			r, err := svc.handleChatBufferedStreamingResponse(resp, c, a, model, model, model, time.Now())
			require.NoError(t, err)
			u = r.Usage
		case "/v1/responses":
			r, err := svc.handleSSEToJSONWithContext(context.Background(), resp, c, a, []byte(stream), model, model)
			require.NoError(t, err)
			u = *r.usage
		}
		require.True(t, u.SimulatedCacheCreation.Simulated, endpoint)
		upstream := gjson.GetBytes(rec.Body.Bytes(), "usage.sub2api_cache_creation_simulation")
		b, err := json.Marshal(u.SimulatedCacheCreation)
		require.NoError(t, err)
		require.JSONEq(t, string(b), upstream.Raw)
		require.Equal(t, 22, u.CacheCreationInputTokens)
		require.Equal(t, 25, u.SimulatedCacheCreation.UpstreamInputTokens)
	}
}
func TestOpenAISimulatedCacheCreationPriceGuard(t *testing.T) {
	cfg := &config.Config{}
	billing := NewBillingService(cfg, nil)
	s := &OpenAIGatewayService{billingService: billing, resolver: NewModelPricingResolver(nil, billing)}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	key := &APIKey{Group: &Group{ID: 1}}
	c.Set("api_key", key)
	zero := 0.0
	key.Group.ModelPricing = []ChannelModelPricing{{Models: []string{"gpt-6.1-sol"}, BillingMode: BillingModeToken, CacheWritePrice: &zero}}
	a := simulationAccount()
	payload := []byte(`{"model":"gpt-6.1-sol","usage":{"input_tokens":30}}`)
	_, changed := s.simulateUsage(nil, c, a, payload)
	require.False(t, changed)
	key.Group.ModelPricing = nil
	_, changed = s.simulateUsage(nil, c, a, payload)
	require.True(t, changed)
	BindCacheCreationBillingMapping(c, ChannelMappingResult{Mapped: true, MappedModel: "gpt-5.4-mini", BillingModelSource: BillingModelSourceChannelMapped}, "gpt-6.1-sol")
	_, changed = s.simulateUsage(nil, c, a, payload, "gpt-6.1-sol")
	require.False(t, changed)
	delete(a.Extra, OpenAISimulateCacheCreationExtraKey)
	_, changed = s.simulateUsage(nil, nil, a, payload)
	require.False(t, changed)
}

func TestOpenAISimulateCacheCreationStructMaskedWrite(t *testing.T) {
	var u apicompat.ResponsesUsage
	require.NoError(t, json.Unmarshal([]byte(`{"input_tokens":1000,"input_tokens_details":{"cached_tokens":100,"cache_write_tokens":0},"cache_creation_input_tokens":500}`), &u))
	require.False(t, applyOpenAISimulatedCacheCreationToResponsesUsageStruct(&u, 3))
}

func TestOpenAISimulatedCacheCreationMultiObjectAndErrorGuards(t *testing.T) {
	// 1. Conflicting multi-object counters must be skipped byte-for-byte (never amplified).
	conflicting := []byte(`{"response":{"status":"completed","error":null,"usage":{"input_tokens":30,"output_tokens":1}},"usage":{"input_tokens":20,"output_tokens":1}}`)
	out, changed := applyOpenAISimulatedCacheCreationToResponsesPayload(conflicting, 3)
	require.False(t, changed)
	require.Equal(t, conflicting, out)

	// 2. Partial eligibility across multiple usage objects must be skipped atomically.
	partial := []byte(`{"response":{"status":"completed","usage":{"input_tokens":20,"output_tokens":1}},"usage":{"input_tokens":2,"output_tokens":1}}`)
	out, changed = applyOpenAISimulatedCacheCreationToResponsesPayload(partial, 3)
	require.False(t, changed)
	require.Equal(t, partial, out)

	// 3. Per-object image token deduction skips when remaining text <= keep, and deducts image tokens cleanly when eligible.
	imgIneligible := []byte(`{"usage":{"input_tokens":20,"output_tokens":1,"input_tokens_details":{"image_tokens":18}}}`)
	out, changed = applyOpenAISimulatedCacheCreationToResponsesPayload(imgIneligible, 3)
	require.False(t, changed)
	require.Equal(t, imgIneligible, out)

	imgEligible := []byte(`{"usage":{"input_tokens":20,"output_tokens":1,"input_tokens_details":{"image_tokens":5}}}`)
	out, changed = applyOpenAISimulatedCacheCreationToResponsesPayload(imgEligible, 3)
	require.True(t, changed)
	require.EqualValues(t, 12, gjson.GetBytes(out, "usage.input_tokens_details.cache_write_tokens").Int())
	require.EqualValues(t, 0, gjson.GetBytes(out, "usage.input_tokens_details.cached_tokens").Int())

	// 4. Error objects/strings inside response or data.response without status="failed" must skip.
	for _, raw := range [][]byte{
		[]byte(`{"response":{"error":{"message":"boom"},"usage":{"input_tokens":25,"output_tokens":1}}}`),
		[]byte(`{"data":{"response":{"error":{"message":"boom"},"usage":{"input_tokens":25,"output_tokens":1}}}}`),
		[]byte(`{"response":{"error":"boom","usage":{"input_tokens":25,"output_tokens":1}}}`),
	} {
		out, changed = applyOpenAISimulatedCacheCreationToResponsesPayload(raw, 3)
		require.False(t, changed, string(raw))
		require.Equal(t, raw, out)
	}
}

func TestOpenAISimulatedCacheCreationImageAndSnapshotParity(t *testing.T) {
	// 1. Single container with image_tokens in response.usage and cached image tokens in tool_usage.image_gen.
	// Uncached image tokens = 8 - 3 = 5, remaining text = 20 - 5 - 5 = 10, with keep=3 -> 7 simulated writes.
	singleWithToolImage := []byte(`{"response":{"status":"completed","usage":{"input_tokens":20,"output_tokens":1,"input_tokens_details":{"cached_tokens":5,"image_tokens":8}}},"tool_usage":{"image_gen":{"input_tokens_details":{"cached_tokens_details":{"image_tokens":3}}}}}`)
	out, changed := applyOpenAISimulatedCacheCreationToResponsesPayload(singleWithToolImage, 3)
	require.True(t, changed)
	require.EqualValues(t, 7, gjson.GetBytes(out, "response.usage.input_tokens_details.cache_write_tokens").Int())
	require.EqualValues(t, 5, gjson.GetBytes(out, "response.usage.input_tokens_details.cached_tokens").Int())

	// 2. Multi-object identical usage + image_output_tokens supplied only via data.tool_usage.image_gen -> must skip cleanly.
	multiWithImageOutput := []byte(`{"response":{"status":"completed","usage":{"input_tokens":20,"output_tokens":1}},"usage":{"input_tokens":20,"output_tokens":1},"data":{"tool_usage":{"image_gen":{"output_tokens_details":{"image_tokens":4}}}}}`)
	out, changed = applyOpenAISimulatedCacheCreationToResponsesPayload(multiWithImageOutput, 3)
	require.False(t, changed)
	require.Equal(t, multiWithImageOutput, out)
}

func TestAdminAccountBulkUpdateCacheSimulation(t *testing.T) {
	flag := OpenAISimulateCacheCreationExtraKey
	keep := OpenAISimulateCacheCreationKeepInputExtraKey
	for _, key := range []string{flag, keep} {
		invalid := []any{nil, "3", 1.5, -1, 1025}
		for _, v := range invalid {
			repo := &accountRepoStubForBulkUpdate{}
			svc := &adminServiceImpl{accountRepo: repo}
			_, err := svc.BulkUpdateAccounts(context.Background(), &BulkUpdateAccountsInput{AccountIDs: []int64{1}, Extra: map[string]any{key: v}})
			require.Error(t, err)
			require.Zero(t, repo.bulkUpdateCalls)
		}
	}
	for _, tc := range []struct {
		key     string
		value   any
		omitted string
	}{{flag, true, keep}, {flag, false, keep}, {keep, 0, flag}, {keep, 1024, flag}} {
		repo := &accountRepoStubForBulkUpdate{getByIDsAccounts: []*Account{{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}}}
		svc := &adminServiceImpl{accountRepo: repo}
		_, err := svc.BulkUpdateAccounts(context.Background(), &BulkUpdateAccountsInput{AccountIDs: []int64{1}, Extra: map[string]any{tc.key: tc.value}})
		require.NoError(t, err)
		require.Equal(t, tc.value, repo.lastBulkUpdate.Extra[tc.key])
		require.NotContains(t, repo.lastBulkUpdate.Extra, tc.omitted)
	}
}
