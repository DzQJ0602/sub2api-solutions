package apicompat

import "testing"

func TestAnthropicResponsesPreservesCacheSimulationAcrossDelta(t *testing.T) {
	meta := &CacheCreationSimulationMetadata{Simulated: true, SimulatedCacheWriteTokens: 7}
	state := NewAnthropicEventToResponsesState()
	AnthropicEventToResponsesEvents(&AnthropicStreamEvent{Type: "message_start", Message: &AnthropicResponse{Usage: AnthropicUsage{InputTokens: 3, CacheCreationInputTokens: 7, Sub2APICacheCreationSimulation: meta}}}, state)
	AnthropicEventToResponsesEvents(&AnthropicStreamEvent{Type: "message_delta", Usage: &AnthropicUsage{CacheCreationInputTokens: 7, OutputTokens: 4}}, state)
	if state.Sub2APICacheCreationSimulation != meta {
		t.Fatal("delta cleared prior cache simulation metadata")
	}
}
