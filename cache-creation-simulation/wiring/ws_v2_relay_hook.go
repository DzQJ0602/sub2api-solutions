// Reference wiring for backend/internal/service/openai_ws_v2/passthrough_relay.go
// Shows TransformUpstreamFrame hook, SimulatedCacheCreation usage tracking,
// and multi-turn metadata accumulation inside finalizeRelayTurnUsage.

package openai_ws_v2

import (
	"encoding/json"

	coderws "github.com/coder/websocket"
	"github.com/tidwall/gjson"
)

// CacheCreationSimulationMetadata mirrors apicompat.CacheCreationSimulationMetadata.
type CacheCreationSimulationMetadata struct {
	Simulated                 bool `json:"simulated"`
	KeepInputTokens           int  `json:"keep_input_tokens"`
	SimulatedCacheWriteTokens int  `json:"simulated_cache_write_tokens"`
	UpstreamInputTokens       int  `json:"upstream_input_tokens"`
	UpstreamCachedTokens      int  `json:"upstream_cached_tokens"`
	UpstreamCacheWriteTokens  int  `json:"upstream_cache_write_tokens"`
}

// RelayUsage represents per-turn or session-aggregated WS v2 passthrough usage.
type RelayUsage struct {
	SimulatedCacheCreation   CacheCreationSimulationMetadata
	InputTokens              int
	ImageInputTokens         int
	ImageCacheReadTokens     int
	OutputTokens             int
	CacheCreationInputTokens int
	CacheReadInputTokens     int
	ImageOutputTokens        int
}

// RelayFrameOptions highlights the upstream frame transform callback added to RelayOptions.
type RelayFrameOptions struct {
	TransformUpstreamFrame func(msgType coderws.MessageType, payload []byte) []byte
}

// ParseSimulatedMetaFromCandidate extracts simulation metadata when CacheCreationInputTokens > 0.
func ParseSimulatedMetaFromCandidate(candidate gjson.Result, merged *RelayUsage, cacheCreationTokens int) {
	if merged == nil || merged.CacheCreationInputTokens != 0 || cacheCreationTokens <= 0 {
		return
	}
	merged.CacheCreationInputTokens = cacheCreationTokens
	if raw := candidate.Get("sub2api_cache_creation_simulation"); raw.Get("simulated").Bool() {
		var meta CacheCreationSimulationMetadata
		if json.Unmarshal([]byte(raw.Raw), &meta) == nil {
			merged.SimulatedCacheCreation = meta
		}
	}
}

// AccumulateTurnSimulationMetadata merges per-turn simulation metadata into connection totals.
func AccumulateTurnSimulationMetadata(sessionUsage, turnUsage *RelayUsage) {
	if sessionUsage == nil || turnUsage == nil {
		return
	}
	if m := turnUsage.SimulatedCacheCreation; m.Simulated {
		if !sessionUsage.SimulatedCacheCreation.Simulated {
			sessionUsage.SimulatedCacheCreation = m
		} else {
			sum := &sessionUsage.SimulatedCacheCreation
			sum.KeepInputTokens += m.KeepInputTokens
			sum.UpstreamInputTokens += m.UpstreamInputTokens
			sum.UpstreamCachedTokens += m.UpstreamCachedTokens
			sum.UpstreamCacheWriteTokens += m.UpstreamCacheWriteTokens
			sum.SimulatedCacheWriteTokens += m.SimulatedCacheWriteTokens
		}
	}
}
