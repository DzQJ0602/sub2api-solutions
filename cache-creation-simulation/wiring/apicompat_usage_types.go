// Reference wiring for backend/internal/pkg/apicompat/types.go
// Shows the simulation metadata struct, masked cache-write detection guard,
// and explicit cached_tokens serialization on ChatUsage when simulation is active.

package apicompat

import "encoding/json"

// CacheCreationSimulationMetadata discloses the original measurement and the pricing adjustment.
type CacheCreationSimulationMetadata struct {
	Simulated                 bool `json:"simulated"`
	KeepInputTokens           int  `json:"keep_input_tokens"`
	SimulatedCacheWriteTokens int  `json:"simulated_cache_write_tokens"`
	UpstreamInputTokens       int  `json:"upstream_input_tokens"`
	UpstreamCachedTokens      int  `json:"upstream_cached_tokens"`
	UpstreamCacheWriteTokens  int  `json:"upstream_cache_write_tokens"`
}

// AnthropicUsage holds token counts in Anthropic format.
type AnthropicUsage struct {
	Sub2APICacheCreationSimulation *CacheCreationSimulationMetadata `json:"sub2api_cache_creation_simulation,omitempty"`
	InputTokens                    int                              `json:"input_tokens"`
	OutputTokens                   int                              `json:"output_tokens"`
	CacheCreationInputTokens       int                              `json:"cache_creation_input_tokens"`
	CacheReadInputTokens           int                              `json:"cache_read_input_tokens"`
}

// CachedImageTokenDetails holds cached image token counts inside token details.
type CachedImageTokenDetails struct {
	ImageTokens int `json:"image_tokens,omitempty"`
}

// ResponsesInputTokensDetails breaks down input token usage.
type ResponsesInputTokensDetails struct {
	ImageTokens         int                      `json:"image_tokens,omitempty"`
	CachedTokensDetails *CachedImageTokenDetails `json:"cached_tokens_details,omitempty"`
	// cached_tokens omits omitempty because downstream Codex clients require the field explicitly.
	CachedTokens        int `json:"cached_tokens"`
	CacheCreationTokens int `json:"cache_creation_tokens,omitempty"`
	CacheWriteTokens    int `json:"cache_write_tokens,omitempty"`
}

// ResponsesUsage holds token counts in Responses API format.
type ResponsesUsage struct {
	// Set when normalization masks a positive provider-specific cache-write alias.
	maskedCacheCreation            bool
	Sub2APICacheCreationSimulation *CacheCreationSimulationMetadata `json:"sub2api_cache_creation_simulation,omitempty"`
	InputTokens                    int                              `json:"input_tokens"`
	OutputTokens                   int                              `json:"output_tokens"`
	TotalTokens                    int                              `json:"total_tokens"`
	CacheCreationInputTokens       int                              `json:"cache_creation_input_tokens,omitempty"`
	InputTokensDetails             *ResponsesInputTokensDetails     `json:"input_tokens_details,omitempty"`
}

// HasPositiveCacheCreationTokens reports whether any canonical or aliased cache-write field was positive.
func (u *ResponsesUsage) HasPositiveCacheCreationTokens() bool {
	if u == nil {
		return false
	}
	d := u.InputTokensDetails
	return u.maskedCacheCreation || u.CacheCreationInputTokens > 0 || (d != nil && (d.CacheWriteTokens > 0 || d.CacheCreationTokens > 0))
}

// ChatTokenDetails provides a breakdown of Chat Completions token usage.
type ChatTokenDetails struct {
	ImageTokens              int                      `json:"image_tokens,omitempty"`
	CachedTokensDetails      *CachedImageTokenDetails `json:"cached_tokens_details,omitempty"`
	CachedTokens             int                      `json:"cached_tokens,omitempty"`
	AudioTokens              int                      `json:"audio_tokens,omitempty"`
	CacheCreationTokens      int                      `json:"cache_creation_tokens,omitempty"`
	CacheWriteTokens         int                      `json:"cache_write_tokens,omitempty"`
	ReasoningTokens          int                      `json:"reasoning_tokens,omitempty"`
	AcceptedPredictionTokens int                      `json:"accepted_prediction_tokens,omitempty"`
	RejectedPredictionTokens int                      `json:"rejected_prediction_tokens,omitempty"`
}

// ChatUsage holds token counts in Chat Completions format.
type ChatUsage struct {
	Sub2APICacheCreationSimulation *CacheCreationSimulationMetadata `json:"sub2api_cache_creation_simulation,omitempty"`
	PromptTokens                   int                              `json:"prompt_tokens"`
	CompletionTokens               int                              `json:"completion_tokens"`
	TotalTokens                    int                              `json:"total_tokens"`
	PromptTokensDetails            *ChatTokenDetails                `json:"prompt_tokens_details,omitempty"`
	CompletionTokensDetails        *ChatTokenDetails                `json:"completion_tokens_details,omitempty"`
}

// MarshalJSON guarantees cached_tokens stays explicitly present when simulation is active.
func (u ChatUsage) MarshalJSON() ([]byte, error) {
	type plain ChatUsage
	if u.Sub2APICacheCreationSimulation == nil || u.PromptTokensDetails == nil {
		return json.Marshal(plain(u))
	}
	type details struct {
		*ChatTokenDetails
		CachedTokens int `json:"cached_tokens"`
	}
	return json.Marshal(struct {
		plain
		Prompt *details `json:"prompt_tokens_details"`
	}{plain(u), &details{u.PromptTokensDetails, u.PromptTokensDetails.CachedTokens}})
}
