package service

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func TestOpenAISimulateCacheCreationCrossFrameHTTP(t *testing.T) {
	model := "gpt-6.2-sol"
	raw := "data: " + `{"type":"response.created","response":{"id":"resp_z","model":"gpt-5.4-mini"}}` + "\n\ndata: " + `{"type":"response.completed","response":{"id":"resp_z","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":30,"output_tokens":1}}}` + "\n\n"
	for _, stream := range []bool{false, true} {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest("POST", "/v1/responses", nil)
		s := newOpenAIRejectedFieldTestService(nil)
		s.billingService = NewBillingService(s.cfg, nil)
		s.resolver = NewModelPricingResolver(nil, s.billingService)
		write := 1e-6
		c.Set("api_key", &APIKey{Group: &Group{ID: 1, ModelPricing: []ChannelModelPricing{{Models: []string{model}, CacheWritePrice: &write}}}})
		resp := newOpenAIRejectedFieldTestResponse(200, raw)
		resp.Header.Set("Content-Type", "text/event-stream")
		var u *OpenAIUsage
		if stream {
			r, e := s.handleStreamingResponse(context.Background(), resp, c, simulationAccount(), time.Now(), model, model)
			require.NoError(t, e)
			u = r.usage
		} else {
			r, e := s.handleSSEToJSONWithContext(context.Background(), resp, c, simulationAccount(), []byte(raw), model, model)
			require.NoError(t, e)
			u = r.usage
		}
		require.Equal(t, 30, u.InputTokens)
		require.Zero(t, u.CacheCreationInputTokens)
		require.NotContains(t, rec.Body.String(), "sub2api_cache_creation_simulation")
	}
}

func TestOpenAISimulateCacheCreationWrappedUsage(t *testing.T) {
	s := &OpenAIGatewayService{billingService: NewBillingService(&config.Config{}, nil)}
	for _, node := range []string{`{"data":{"usage":{"input_tokens":20}}}`, `{"data":{"response":{"usage":{"input_tokens":20}}}}`, `{"data":{"usage":{"prompt_tokens":20}}}`} {
		raw := []byte(node)
		out, ok := s.simulateUsage(nil, nil, simulationAccount(), raw, "gpt-6.1-sol")
		require.True(t, ok)
		_, u := simulationUsageObject(gjson.ParseBytes(out))
		require.EqualValues(t, 17, u.Get("sub2api_cache_creation_simulation.simulated_cache_write_tokens").Int())
		split := strings.Replace(node, "20", "\ndata: 20", 1)
		out = s.simulateBufferedSSE(nil, nil, simulationAccount(), []byte("data: "+split+"\n\n"), "gpt-6.1-sol")
		require.Contains(t, string(out), "simulated_cache_write_tokens")
	}
	for _, raw := range []string{`{"usage":{"input_tokens":1000,"input_tokens_details":{"cached_tokens":100,"cache_write_tokens":0},"cache_creation_input_tokens":500}}`, `{"data":{"response":{"status":"failed","usage":{"input_tokens":20}}}}`, `{"data":{"type":"error","usage":{"input_tokens":20}}}`} {
		out, ok := s.simulateUsage(nil, nil, simulationAccount(), []byte(raw), "gpt-6.1-sol")
		require.False(t, ok)
		require.Equal(t, raw, string(out))
	}
}

func TestOpenAISimulateCacheCreationNativeAnthropic(t *testing.T) {
	for _, model := range []string{"gpt-6.1-sol", "gpt-5.4-mini"} {
		for _, endpoint := range []string{"responses", "chat", "messages"} {
			for _, stream := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/stream=%t", model, endpoint, stream), func(t *testing.T) {
					start := `{"type":"message_start","message":{"id":"msg_a","model":"` + model + `","role":"assistant","content":[],"usage":{"input_tokens":17,"cache_read_input_tokens":5,"output_tokens":1}}}`
					raw := "event: message_start\ndata: " + start + "\n\nevent: message_delta\ndata: " + `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}` + "\n\nevent: message_stop\ndata: " + `{"type":"message_stop"}` + "\n\n"
					if endpoint == "messages" && !stream {
						raw = gjson.Get(start, "message").Raw
					}
					rec := httptest.NewRecorder()
					c, _ := gin.CreateTestContext(rec)
					c.Request = httptest.NewRequest("POST", "/"+endpoint, nil)
					resp := newOpenAIRejectedFieldTestResponse(200, raw)
					s := &OpenAIGatewayService{cfg: &config.Config{}}
					s.billingService = NewBillingService(s.cfg, nil)
					a := simulationAccount()
					var r *OpenAIForwardResult
					var e error
					switch endpoint {
					case "responses":
						if stream {
							r, e = s.handleResponsesStreamingFromNativeAnthropic(resp, c, a, model, model, model, nil, time.Now(), apicompat.ResponsesClientToolMapping{})
						} else {
							r, e = s.handleResponsesBufferedFromNativeAnthropic(resp, c, a, model, model, model, nil, time.Now(), apicompat.ResponsesClientToolMapping{})
						}
					case "chat":
						if stream {
							r, e = s.handleCCStreamingFromNativeAnthropic(resp, c, a, model, model, model, nil, time.Now())
						} else {
							r, e = s.handleCCBufferedFromNativeAnthropic(resp, c, a, model, model, model, nil, time.Now())
						}
					case "messages":
						if stream {
							r, e = s.handleNativeAnthropicStreamingResponse(context.Background(), resp, c, a, model, model, model, nil, time.Now())
						} else {
							r, e = s.handleNativeAnthropicBufferedResponse(context.Background(), resp, c, a, model, model, model, nil, time.Now())
						}
					}
					require.NoError(t, e)
					require.Equal(t, 22, r.Usage.InputTokens)
					require.Equal(t, 5, r.Usage.CacheReadInputTokens)
					if model == "gpt-6.1-sol" {
						require.Equal(t, 14, r.Usage.CacheCreationInputTokens)
						require.Contains(t, rec.Body.String(), `"simulated_cache_write_tokens":14`)
					} else {
						require.Zero(t, r.Usage.CacheCreationInputTokens)
						require.NotContains(t, rec.Body.String(), "sub2api_cache_creation_simulation")
					}
				})
			}
		}
	}
}

type cacheSimulationTurnRepo struct {
	AccountRepository
	latest atomic.Pointer[Account]
}

func (r *cacheSimulationTurnRepo) GetOpenAITurnAdmission(context.Context, int64) (*Account, *Account, error) {
	return r.latest.Load(), nil, nil
}
func TestOpenAIWSV2PassthroughCacheSimulationAcrossTurns(t *testing.T) {
	cfg := passthroughLifecycleConfig()
	up := newStagedPassthroughConn()
	s := newPassthroughLifecycleService(cfg, up)
	s.billingService = NewBillingService(cfg, nil)
	a := passthroughLifecycleAccount()
	repo := &cacheSimulationTurnRepo{}
	repo.latest.Store(a)
	s.accountRepo = repo
	after := make(chan *OpenAIForwardResult, 5)
	server, _ := startPassthroughLifecycleServer(t, context.Background(), s, a, &OpenAIWSIngressHooks{AfterTurn: func(_ int, r *OpenAIForwardResult, _ error) { after <- r }})
	defer server.Close()
	s.billingService = NewBillingService(cfg, &PricingService{pricingData: map[string]*LiteLLMModelPricing{"gpt-6.2-sol": {InputCostPerToken: 1e-6, CacheCreationInputTokenCost: 2e-6}, "gpt-5.4-mini": {InputCostPerToken: 1e-6}}})
	create := `{"type":"response.create","model":"gpt-6.2-sol"}`
	client := dialPassthroughLifecycleClientWithPayload(t, server, create)
	defer client.CloseNow()
	for i, enabled := range []bool{false, true, false, true, true} {
		if i > 0 {
			latest := passthroughLifecycleAccount()
			latest.Extra = maps.Clone(a.Extra)
			latest.Extra[OpenAISimulateCacheCreationExtraKey] = enabled
			repo.latest.Store(latest)
			require.NoError(t, client.Write(context.Background(), coderws.MessageText, []byte(create)))
		}
		requirePassthroughUpstreamWrite(t, up, 3*time.Second)
		if i == 3 {
			up.Send(`{"type":"response.created","response":{"id":"resp_3","model":"gpt-5.4-mini"}}`)
			_, err := readPassthroughLifecycleFrame(t, client, 3*time.Second)
			require.NoError(t, err)
		}
		up.Send(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_%d","usage":{"input_tokens":14,"output_tokens":2}}}`, i))
		payload, err := readPassthroughLifecycleFrame(t, client, 3*time.Second)
		require.NoError(t, err)
		want := enabled && i != 3
		require.Equal(t, want, gjson.GetBytes(payload, "response.usage.sub2api_cache_creation_simulation.simulated").Bool(), "turn %d", i+1)
		select {
		case r := <-after:
			require.NotNil(t, r)
			require.Equal(t, want, r.Usage.SimulatedCacheCreation.Simulated)
			evidUsage, ok := extractOpenAIUsageFromJSONBytes(payload)
			require.True(t, ok)
			require.True(t, r.Usage == evidUsage, "WS relay usage must match an independent parse of the terminal evidence")
			require.NotNil(t, r.cacheSimulationTurnAccount)
			require.Equal(t, enabled, r.cacheSimulationTurnAccount.IsOpenAISimulateCacheCreationEnabled())
		case <-time.After(3 * time.Second):
			t.Fatal("missing completed turn usage")
		}
	}
}

func TestOpenAISimulateCacheCreationMultipleUsageObjects(t *testing.T) {
	for _, input := range []string{"input_tokens", "prompt_tokens"} {
		usage := fmt.Sprintf(`{"%s":20,"output_tokens":1}`, input)
		payload := []byte(fmt.Sprintf(`{"type":"response.completed","response":{"usage":%s},"usage":%s,"data":{"response":{"usage":%s},"usage":%s}}`, usage, usage, usage, usage))
		for _, path := range simulationUsagePaths {
			for _, block := range []string{"cache_creation_input_tokens", "sub2api_cache_creation_simulation.simulated"} {
				var val any = 5
				if block != "cache_creation_input_tokens" {
					val = true
				}
				blocked, err := sjson.SetBytes(payload, path+"."+block, val)
				require.NoError(t, err)
				out, changed := simulateCacheCreationPayload(blocked, 3, input)
				require.False(t, changed)
				require.Equal(t, blocked, out)
			}
		}
		out, changed := simulateCacheCreationPayload(payload, 3, input)
		require.True(t, changed)
		for _, path := range simulationUsagePaths {
			u := gjson.GetBytes(out, path)
			require.JSONEq(t, gjson.GetBytes(out, "usage").Raw, u.Raw)
			require.EqualValues(t, 20, u.Get(input).Int())
			require.Equal(t, "0", u.Get(input+"_details.cached_tokens").Raw)
			require.EqualValues(t, 17, u.Get(input+"_details.cache_write_tokens").Int())
			require.True(t, u.Get("sub2api_cache_creation_simulation.simulated").Bool())
		}
		httpUsage, ok := extractOpenAIUsageFromJSONBytes(out)
		require.True(t, ok)
		require.True(t, httpUsage.SimulatedCacheCreation.Simulated)
		require.Equal(t, 17, httpUsage.CacheCreationInputTokens)
	}
}

func TestOpenAISimulateCacheCreationNativeInputRevision(t *testing.T) {
	const model = "gpt-6.1-sol"
	for _, tc := range []struct {
		name, fields            string
		total, writes, upstream int
	}{
		{"down", `"input_tokens":2,`, 2, 0, 0},
		{"zero", `"input_tokens":0,`, 0, 0, 0},
		{"up", `"input_tokens":50,`, 50, 47, 50},
		{"omitted", "", 20, 17, 20},
		{"real", `"input_tokens":2,"cache_creation_input_tokens":5,`, 7, 5, 0},
	} {
		for _, endpoint := range []string{"responses", "chat", "messages"} {
			t.Run(tc.name+"/"+endpoint, func(t *testing.T) {
				raw := "event: message_start\ndata: " + `{"type":"message_start","message":{"id":"msg_a","model":"gpt-6.1-sol","role":"assistant","content":[],"usage":{"input_tokens":20}}}` + "\n\nevent: message_delta\ndata: " + `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{` + tc.fields + `"output_tokens":10}}` + "\n\nevent: message_stop\ndata: " + `{"type":"message_stop"}` + "\n\n"
				rec := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(rec)
				ctx := context.Background()
				c.Request = httptest.NewRequest("POST", "/"+endpoint, nil).WithContext(ctx)
				resp := newOpenAIRejectedFieldTestResponse(200, raw)
				s := &OpenAIGatewayService{cfg: &config.Config{}}
				s.billingService = NewBillingService(s.cfg, nil)
				a := simulationAccount()
				var r *OpenAIForwardResult
				var err error
				switch endpoint {
				case "responses":
					r, err = s.handleResponsesStreamingFromNativeAnthropic(resp, c, a, model, model, model, nil, time.Now(), apicompat.ResponsesClientToolMapping{})
				case "chat":
					r, err = s.handleCCStreamingFromNativeAnthropic(resp, c, a, model, model, model, nil, time.Now())
				case "messages":
					r, err = s.handleNativeAnthropicStreamingResponse(ctx, resp, c, a, model, model, model, nil, time.Now())
				}
				require.NoError(t, err)
				require.Equal(t, tc.total, r.Usage.InputTokens)
				require.Equal(t, tc.writes, r.Usage.CacheCreationInputTokens)
				require.Equal(t, 10, r.Usage.OutputTokens)
				require.Equal(t, tc.upstream != 0, r.Usage.SimulatedCacheCreation.Simulated)
				require.Equal(t, tc.upstream, r.Usage.SimulatedCacheCreation.UpstreamInputTokens)
				var terminal gjson.Result
				for _, line := range strings.Split(rec.Body.String(), "\n") {
					data, ok := extractOpenAISSEDataLine(line)
					if !ok {
						continue
					}
					for _, path := range []string{"response.usage", "usage"} {
						if u := gjson.Get(data, path); u.IsObject() {
							terminal = u
						}
					}
				}
				require.True(t, terminal.IsObject())
				input, writes, output := "input_tokens", "cache_creation_input_tokens", "output_tokens"
				want := tc.total
				if endpoint == "messages" {
					want -= tc.writes
				}
				if endpoint == "chat" {
					input = "prompt_tokens"
					output = "completion_tokens"
					writes = "prompt_tokens_details.cache_write_tokens"
					if tc.name == "real" {
						writes = "prompt_tokens_details.cache_creation_tokens"
					}
				}
				require.Equal(t, fmt.Sprint(want), terminal.Get(input).Raw)
				require.EqualValues(t, 10, terminal.Get(output).Int())
				require.EqualValues(t, tc.writes, terminal.Get(writes).Int())
				require.Equal(t, tc.upstream != 0, terminal.Get("sub2api_cache_creation_simulation.simulated").Bool())
				require.EqualValues(t, tc.upstream, terminal.Get("sub2api_cache_creation_simulation.upstream_input_tokens").Int())
			})
		}
	}
}
