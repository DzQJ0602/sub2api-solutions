package service

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"math"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const (
	OpenAISimulateCacheCreationExtraKey          = "openai_simulate_cache_creation"
	OpenAISimulateCacheCreationKeepInputExtraKey = "openai_simulate_cache_creation_keep_input"
	defaultOpenAISimulateCacheCreationKeepInput  = 3
	maxOpenAISimulateCacheCreationKeepInput      = 1024
)

type OpenAISimulatedCacheCreationMeta = apicompat.CacheCreationSimulationMetadata

func (a *Account) IsOpenAISimulateCacheCreationEnabled() bool {
	return a != nil && a.Platform == PlatformOpenAI && a.Extra[OpenAISimulateCacheCreationExtraKey] == true
}
func simulationKeepInput(v any) (int, bool) {
	var n int64
	switch x := v.(type) {
	case int:
		n = int64(x)
	case int64:
		n = x
	case float64:
		if math.Trunc(x) != x || x < 0 || x > maxOpenAISimulateCacheCreationKeepInput {
			return 0, false
		}
		n = int64(x)
	default:
		return 0, false
	}
	return int(n), n >= 0 && n <= maxOpenAISimulateCacheCreationKeepInput
}
func (a *Account) OpenAISimulateCacheCreationKeepInput() int {
	if a != nil {
		if n, ok := simulationKeepInput(a.Extra[OpenAISimulateCacheCreationKeepInputExtraKey]); ok {
			return n
		}
	}
	return defaultOpenAISimulateCacheCreationKeepInput
}

// NormalizeCacheSimulationExtra validates only explicitly supplied keys.
func NormalizeCacheSimulationExtra(extra map[string]any) (map[string]any, error) {
	if v, exists := extra[OpenAISimulateCacheCreationExtraKey]; exists {
		if _, ok := v.(bool); !ok {
			return nil, infraerrors.BadRequest("INVALID_CACHE_CREATION_SIMULATION", "openai_simulate_cache_creation must be boolean")
		}
	}
	if v, exists := extra[OpenAISimulateCacheCreationKeepInputExtraKey]; exists {
		n, ok := simulationKeepInput(v)
		if !ok {
			return nil, infraerrors.BadRequest("INVALID_CACHE_CREATION_KEEP_INPUT", "openai_simulate_cache_creation_keep_input must be an integer from 0 to 1024")
		}
		extra = maps.Clone(extra)
		extra[OpenAISimulateCacheCreationKeepInputExtraKey] = n
	}
	return extra, nil
}
func normalizeOpenAISimulateCacheCreationUpdateExtra(account *Account, input *UpdateAccountInput, currentNormalized map[string]any) (map[string]any, error) {
	out, err := NormalizeCacheSimulationExtra(currentNormalized)
	if err != nil || account.Platform != PlatformOpenAI {
		return out, err
	}
	out = maps.Clone(out)
	for _, key := range []string{OpenAISimulateCacheCreationExtraKey, OpenAISimulateCacheCreationKeepInputExtraKey} {
		if _, provided := input.Extra[key]; !provided {
			if v, exists := account.Extra[key]; exists {
				if out == nil {
					out = make(map[string]any)
				}
				out[key] = v
			}
		}
	}
	return out, nil
}

func cacheSimulationValue(m *OpenAISimulatedCacheCreationMeta) OpenAISimulatedCacheCreationMeta {
	if m == nil {
		return OpenAISimulatedCacheCreationMeta{}
	}
	return *m
}

func parseCacheSimulationMeta(u gjson.Result) OpenAISimulatedCacheCreationMeta {
	raw := u.Get("sub2api_cache_creation_simulation")
	if !raw.Get("simulated").Bool() {
		return OpenAISimulatedCacheCreationMeta{}
	}
	var m OpenAISimulatedCacheCreationMeta
	if json.Unmarshal([]byte(raw.Raw), &m) != nil {
		return OpenAISimulatedCacheCreationMeta{}
	}
	return m
}

type simulationForwardPriceKey struct{}
type simulationBillingMapping struct {
	ChannelMappingResult
	requested string
}

const simulationBillingMappingKey = "sub2api.cache_creation.billing_mapping"

func BindCacheCreationBillingMapping(c *gin.Context, m ChannelMappingResult, requested string) {
	c.Set(simulationBillingMappingKey, simulationBillingMapping{m, requested})
}
func (s *OpenAIGatewayService) supportsOpenAISimulatedCacheCreation(ctx context.Context, c *gin.Context, observer *upstreamResponseModelObserver, a *Account, payload []byte, nativeInput int, models ...string) bool {
	if s == nil || !a.IsOpenAISimulateCacheCreationEnabled() || s.billingService == nil {
		return false
	}

	var key *APIKey
	var mapping simulationBillingMapping
	if c != nil {
		if ctx == nil && c.Request != nil {
			ctx = c.Request.Context()
		}
		v, _ := c.Get("api_key")
		key, _ = v.(*APIKey)
		v, _ = c.Get(simulationBillingMappingKey)
		mapping, _ = v.(simulationBillingMapping)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = withModelBillingConfig(ctx, s.settingService)
	if key != nil && key.GroupID != nil && key.Group == nil {
		return false
	}
	reported := firstValidTrimmedGJSONString(payload, "response.model", "model", "data.response.model", "data.model", "message.model")
	requested := firstNonEmpty(mapping.requested, APIKeyMappedModelFromContext(ctx))
	primary, _ := ctx.Value(simulationForwardPriceKey{}).(string)
	if primary == "" && len(models) > 0 && !mapping.Mapped && key != nil && requested != "" && MapAPIKeyModel(key, models[0]) == requested {
		primary = requested
	}
	switch mapping.BillingModelSource {
	case BillingModelSourceRequested:
		primary = requested
	case BillingModelSourceChannelMapped:
		if mapping.Mapped {
			primary = mapping.MappedModel
		}
	}
	candidates := append([]string{}, models...)
	forward, _ := openAIForwardModelFromContext(ctx)
	candidates = append(candidates, mapping.MappedModel, requested, forward.model)
	if firstUsageBillingModel(candidates) == "" && primary == "" {
		candidates = append(candidates, reported)
	}
	price := func(model string) (eligible, found bool) {
		if s.resolver != nil && key != nil && key.Group != nil {
			gid := key.Group.ID
			r := s.resolver.Resolve(ctx, PricingInput{Model: model, GroupID: &gid, Group: key.Group})
			if r.Mode != BillingModeToken && r.Mode != "" {
				return false, true
			}
			n := 1
			if gate := openAILongContextBillingGate(a); r.longContextPricingEnabled || (gate != nil && *gate) {
				u, _, _ := openAIUsageSnapshot(payload)
				n = max(nativeInput, u.InputTokens)
			}
			p := s.resolver.GetIntervalPricing(r, n)
			return p != nil && p.CacheCreationPricePerToken > 0, p != nil
		}
		p, err := s.billingService.GetModelPricing(model)
		return err == nil && p != nil && p.CacheCreationPricePerToken > 0, err == nil && p != nil
	}
	// A response-model channel can settle on either card. Require a positive
	// write rate on both when the upstream declaration is priced.
	if observer.Conflict() {
		return false
	}
	for _, declaration := range []string{reported, observer.Model()} {
		if declaration == "" {
			continue
		}
		if mapping.BillingModelSource == BillingModelSourceResponse {
			if identified, _ := s.hasIdentifiedOpenAIResponsePricing(ctx, declaration, key); !identified {
				return false
			}
		}
		if ok, found := price(declaration); !ok && (found || mapping.BillingModelSource == BillingModelSourceResponse) {
			return false
		}
	}
	for _, model := range usageBillingModelCandidates(primary, candidates...) {
		if ok, found := price(model); found {
			return ok
		}
	}
	return false
}
func simulationMetadata(total, cached, image, keep int) *OpenAISimulatedCacheCreationMeta {
	if keep < 0 || keep > maxOpenAISimulateCacheCreationKeepInput || cached > total || image > total-cached {
		return nil
	}
	available := total - cached - image
	if available <= keep {
		return nil
	}
	return &OpenAISimulatedCacheCreationMeta{Simulated: true, KeepInputTokens: keep, SimulatedCacheWriteTokens: available - keep, UpstreamInputTokens: total, UpstreamCachedTokens: cached}
}
func applyOpenAISimulatedCacheCreationToResponsesPayload(payload []byte, keepInput int) ([]byte, bool) {
	return simulateCacheCreationPayload(payload, keepInput, "input_tokens")
}
func applyOpenAISimulatedCacheCreationToChatPayload(payload []byte, keepInput int) ([]byte, bool) {
	return simulateCacheCreationPayload(payload, keepInput, "prompt_tokens")
}

var simulationUsagePaths = [...]string{"response.usage", "usage", "data.response.usage", "data.usage"}

func simulationUsageObject(doc gjson.Result) (string, gjson.Result) {
	for _, path := range simulationUsagePaths {
		if u := doc.Get(path); u.IsObject() {
			return path, u
		}
	}
	return "", gjson.Result{}
}

func hasAnyPositiveUpstreamCacheCreationTokens(u gjson.Result) bool {
	for _, path := range []string{"input_tokens_details.cache_write_tokens", "prompt_tokens_details.cache_write_tokens", "input_tokens_details.cache_creation_tokens", "prompt_tokens_details.cache_creation_tokens", "cache_write_tokens", "cache_creation_input_tokens", "cache_write_input_tokens", "cache_creation_tokens", "cache_creation.ephemeral_5m_input_tokens", "cache_creation.ephemeral_1h_input_tokens"} {
		if u.Get(path).Int() > 0 {
			return true
		}
	}
	return false
}

func hasNonEmptyErrorField(v gjson.Result) bool {
	return v.IsObject() || v.Type == gjson.True || (v.Type == gjson.String && strings.TrimSpace(v.Str) != "")
}

var simulationUsageImagePaths = [...]struct {
	usagePath string
	imagePath string
}{
	{"response.usage", "response.tool_usage.image_gen"},
	{"usage", "tool_usage.image_gen"},
	{"data.response.usage", "data.response.tool_usage.image_gen"},
	{"data.usage", "data.tool_usage.image_gen"},
}

type simulationPayloadCandidate struct {
	path   string
	field  string
	cached int
	parsed OpenAIUsage
	meta   *OpenAISimulatedCacheCreationMeta
}

func simulateCacheCreationPayload(payload []byte, keep int, input string) ([]byte, bool) {
	if !bytes.Contains(payload, []byte(`"usage"`)) || !gjson.ValidBytes(payload) {
		return payload, false
	}
	doc := gjson.ParseBytes(payload)
	for _, prefix := range []string{"", "data."} {
		typ := doc.Get(prefix + "type").Str
		if typ == "response.failed" || typ == "error" ||
			doc.Get(prefix+"status").Str == "failed" ||
			doc.Get(prefix+"response.status").Str == "failed" ||
			hasNonEmptyErrorField(doc.Get(prefix+"error")) ||
			hasNonEmptyErrorField(doc.Get(prefix+"response.error")) {
			return payload, false
		}
	}
	for _, pair := range simulationUsageImagePaths {
		u := doc.Get(pair.usagePath)
		if u.Get("sub2api_cache_creation_simulation.simulated").Bool() || hasAnyPositiveUpstreamCacheCreationTokens(u) {
			return payload, false
		}
	}

	snapshot, _, _ := openAIUsageSnapshot(payload)
	var candidates []simulationPayloadCandidate
	for _, pair := range simulationUsageImagePaths {
		u := doc.Get(pair.usagePath)
		if !u.IsObject() {
			continue
		}
		parsed, ok := openAIUsageFromGJSON(u)
		if !ok {
			return payload, false
		}
		mergeHostedImageGenToolUsage(doc.Get(pair.imagePath), &parsed)
		field := input
		if field == "" {
			field = "input_tokens"
			if u.Get("prompt_tokens").Exists() && !u.Get("input_tokens").Exists() {
				field = "prompt_tokens"
			}
		}
		cached := openAICacheReadTokensFromUsage(u)
		image := max(0, parsed.ImageInputTokens-parsed.ImageCacheReadTokens)
		m := simulationMetadata(int(u.Get(field).Int()), cached, image, keep)
		if m == nil {
			// All-or-nothing: do not leave a multi-object payload partially simulated.
			return payload, false
		}
		candidates = append(candidates, simulationPayloadCandidate{
			path:   pair.usagePath,
			field:  field,
			cached: cached,
			parsed: parsed,
			meta:   m,
		})
	}
	if len(candidates) == 0 {
		return payload, false
	}
	if len(candidates) == 1 && (candidates[0].parsed.ImageInputTokens != snapshot.ImageInputTokens || candidates[0].parsed.ImageCacheReadTokens != snapshot.ImageCacheReadTokens) {
		c0 := &candidates[0]
		c0.parsed.ImageInputTokens = snapshot.ImageInputTokens
		c0.parsed.ImageCacheReadTokens = snapshot.ImageCacheReadTokens
		image := max(0, snapshot.ImageInputTokens-snapshot.ImageCacheReadTokens)
		c0.meta = simulationMetadata(c0.meta.UpstreamInputTokens, c0.cached, image, keep)
		if c0.meta == nil {
			return payload, false
		}
	}
	if len(candidates) > 1 {
		first := candidates[0]
		for _, c := range candidates[1:] {
			if c.parsed != first.parsed || *c.meta != *first.meta || c.cached != first.cached {
				return payload, false
			}
		}
		if snapshot != first.parsed {
			return payload, false
		}
	}

	out := payload
	for _, c := range candidates {
		details := c.path + "." + c.field + "_details."
		var err error
		out, err = sjson.SetBytes(out, details+"cached_tokens", c.cached)
		if err == nil {
			out, err = sjson.SetBytes(out, details+"cache_write_tokens", c.meta.SimulatedCacheWriteTokens)
		}
		if err == nil {
			out, err = sjson.SetBytes(out, c.path+".sub2api_cache_creation_simulation", c.meta)
		}
		if err != nil {
			return payload, false
		}
	}
	return out, true
}
func applyOpenAISimulatedCacheCreationToResponsesUsageStruct(u *apicompat.ResponsesUsage, keep int) bool {
	if u == nil || u.HasPositiveCacheCreationTokens() || (u.Sub2APICacheCreationSimulation != nil && u.Sub2APICacheCreationSimulation.Simulated) {
		return false
	}
	d := u.InputTokensDetails
	if d == nil {
		d = &apicompat.ResponsesInputTokensDetails{}
	}
	cachedImage := 0
	if d.CachedTokensDetails != nil {
		cachedImage = d.CachedTokensDetails.ImageTokens
	}
	m := simulationMetadata(u.InputTokens, max(0, d.CachedTokens), max(0, d.ImageTokens-cachedImage), keep)
	if m == nil {
		return false
	}
	d.CachedTokens = m.UpstreamCachedTokens
	d.CacheWriteTokens = m.SimulatedCacheWriteTokens
	u.InputTokensDetails = d
	u.CacheCreationInputTokens = d.CacheWriteTokens
	u.Sub2APICacheCreationSimulation = m
	return true
}
func (s *OpenAIGatewayService) simulateUsage(ctx context.Context, c *gin.Context, a *Account, payload []byte, models ...string) ([]byte, bool) {
	observer := upstreamResponseModelObserverFromContext(c)
	if observer == nil && a.IsOpenAISimulateCacheCreationEnabled() {
		observer = beginUpstreamResponseModelObservation(c)
	}
	return s.simulateObservedUsage(ctx, c, observer, a, payload, models...)
}
func (s *OpenAIGatewayService) simulateObservedUsage(ctx context.Context, c *gin.Context, observer *upstreamResponseModelObserver, a *Account, payload []byte, models ...string) ([]byte, bool) {
	if !a.IsOpenAISimulateCacheCreationEnabled() {
		return payload, false
	}
	if observer != nil {
		observer.Observe(firstValidTrimmedGJSONString(payload, "response.model", "model", "data.response.model", "data.model"), false)
	}
	if !bytes.Contains(payload, []byte(`"usage"`)) {
		return payload, false
	}
	if !s.supportsOpenAISimulatedCacheCreation(ctx, c, observer, a, payload, 0, models...) {
		return payload, false
	}
	return simulateCacheCreationPayload(payload, a.OpenAISimulateCacheCreationKeepInput(), "")
}
func (s *OpenAIGatewayService) simulateBufferedSSE(ctx context.Context, c *gin.Context, a *Account, body []byte, models ...string) []byte {
	if !a.IsOpenAISimulateCacheCreationEnabled() || !bytes.Contains(body, []byte(`"usage"`)) {
		return body
	}
	observer := upstreamResponseModelObserverFromContext(c)
	if observer == nil {
		observer = beginUpstreamResponseModelObservation(c)
	}
	lines := strings.Split(string(body), "\n")
	var event string
	var indexes []int
	var parts []string
	changed := false
	flush := func() {
		if len(parts) > 0 && event != "response.failed" && event != "error" {
			joined := strings.Join(parts, "\n")
			if out, ok := s.simulateObservedUsage(ctx, c, observer, a, []byte(joined), models...); ok {
				// Collapse a multiline JSON value to a single SSE data field.
				var compact bytes.Buffer
				if json.Compact(&compact, out) == nil {
					lines[indexes[0]] = "data: " + compact.String()
					for _, idx := range indexes[1:] {
						lines[idx] = ":"
					}
					changed = true
				}
			} else if len(parts) > 1 && !gjson.Valid(joined) {
				// Some upstreams omit blank separators between complete JSON events.
				for j, part := range parts {
					if b, ok := s.simulateObservedUsage(ctx, c, observer, a, []byte(part), models...); ok {
						lines[indexes[j]] = "data: " + string(b)
						changed = true
					}
				}
			}
		}
		indexes = indexes[:0]
		parts = parts[:0]
		event = ""
	}
	for i, line := range lines {
		line = strings.TrimSuffix(line, "\r")
		if line == "" {
			flush()
			continue
		}
		if t, ok := extractOpenAISSEEventLine(line); ok {
			event = t
			continue
		}
		if data, ok := extractOpenAISSEDataLine(line); ok {
			parts = append(parts, data)
			indexes = append(indexes, i)
		}
	}
	flush()
	if !changed {
		return body
	}
	return []byte(strings.Join(lines, "\n"))
}

// nativeCacheSimulation retains upstream counters across partial Anthropic usage deltas.
type nativeCacheSimulation struct {
	raw               ClaudeUsage
	realWrite         bool
	reverted          bool
	explicitZeroInput bool
	meta              *OpenAISimulatedCacheCreationMeta
}

func (n *nativeCacheSimulation) transform(s *OpenAIGatewayService, ctx context.Context, c *gin.Context, a *Account, body []byte, models ...string) ([]byte, bool) {
	n.reverted = false
	n.explicitZeroInput = false
	if !a.IsOpenAISimulateCacheCreationEnabled() || !bytes.Contains(body, []byte(`"usage"`)) {
		return body, false
	}
	doc := gjson.ParseBytes(body)
	path := "usage"
	switch doc.Get("type").Str {
	case "message_start":
		path = "message.usage"
	case "", "message", "message_delta":
	default:
		return body, false
	}
	u := doc.Get(path)
	if !u.IsObject() {
		return body, false
	}
	var src apicompat.AnthropicUsage
	if json.Unmarshal([]byte(u.Raw), &src) != nil {
		return body, false
	}
	// The ordinary merge preserves omitted counters. An explicit zero revises
	// the exclusive input bucket, including when simulated writes are retracted.
	n.explicitZeroInput = u.Get("input_tokens").Type == gjson.Number && src.InputTokens == 0
	if n.explicitZeroInput {
		n.raw.InputTokens = 0
	}
	mergeAnthropicUsage(&n.raw, src)
	n.realWrite = n.realWrite || hasAnyPositiveUpstreamCacheCreationTokens(u) || src.Sub2APICacheCreationSimulation != nil
	total := n.raw.InputTokens + n.raw.CacheReadInputTokens
	var m *OpenAISimulatedCacheCreationMeta
	if !n.realWrite && s.supportsOpenAISimulatedCacheCreation(ctx, c, upstreamResponseModelObserverFromContext(c), a, body, total, models...) {
		m = simulationMetadata(total, n.raw.CacheReadInputTokens, 0, a.OpenAISimulateCacheCreationKeepInput())
	}
	if m == nil {
		if n.meta != nil {
			// An authoritative real write can arrive after message_start. Restore the
			// original uncached bucket even when this delta omits input_tokens.
			out, err := sjson.SetBytes(body, path+".input_tokens", n.raw.InputTokens)
			if err == nil {
				out, err = sjson.SetBytes(out, path+".cache_creation_input_tokens", n.raw.CacheCreationInputTokens)
			}
			if err == nil {
				n.meta = nil
				n.reverted = true
				return out, true
			}
		}
		return body, false
	}
	// Keep the provider's inclusive prompt total, and synchronize its miss bucket
	// when present so downstream normalizers agree on the uncached input.
	out, err := sjson.SetBytes(body, path+".input_tokens", m.KeepInputTokens)
	if err == nil && src.PromptCacheMissTokens != nil {
		out, err = sjson.SetBytes(out, path+".prompt_cache_miss_tokens", m.KeepInputTokens)
	}
	if err == nil {
		out, err = sjson.SetBytes(out, path+".cache_creation_input_tokens", m.SimulatedCacheWriteTokens)
	}
	if err == nil {
		out, err = sjson.SetBytes(out, path+".sub2api_cache_creation_simulation", m)
	}
	if err != nil {
		return body, false
	}
	n.meta = m
	return out, true
}

// Positive counters are merged by the native handlers after the transform.
// Apply explicit resets first so sparse or zero-valued revisions are retained.
func (n *nativeCacheSimulation) resetUsageBuckets(usage *ClaudeUsage) {
	if n.explicitZeroInput || (n.meta != nil && n.meta.KeepInputTokens == 0) {
		usage.InputTokens = 0
	}
	if n.reverted {
		usage.CacheCreationInputTokens = 0
	}
}

func (n *nativeCacheSimulation) openAIUsage(u *ClaudeUsage) OpenAIUsage {
	result := claudeUsageToOpenAIUsage(u)
	result.SimulatedCacheCreation = cacheSimulationValue(n.meta)
	return result
}
