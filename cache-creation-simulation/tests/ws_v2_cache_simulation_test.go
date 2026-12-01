package openai_ws_v2

import (
	"context"
	coderws "github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestCacheCreationSimulationRelay(t *testing.T) {
	raw := []byte(`{"type":"response.completed","response":{"id":"resp_cache","usage":{"input_tokens":10,"output_tokens":1}}}`)
	adjusted := []byte(`{"type":"response.completed","response":{"id":"resp_cache","usage":{"input_tokens":10,"output_tokens":1,"input_tokens_details":{"cached_tokens":1,"cache_write_tokens":6},"sub2api_cache_creation_simulation":{"simulated":true,"upstream_input_tokens":10,"upstream_cached_tokens":1,"upstream_cache_write_tokens":0,"keep_input_tokens":3,"simulated_cache_write_tokens":6}}}}`)
	client := newPassthroughTestFrameConn(nil, false)
	up := newPassthroughTestFrameConn([]passthroughTestFrame{{msgType: coderws.MessageText, payload: raw}}, true)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result, exit := Relay(ctx, client, up, []byte(`{"type":"response.create","model":"gpt-6.2-sol"}`), RelayOptions{TransformUpstreamFrame: func(coderws.MessageType, []byte) []byte { return adjusted }})
	require.Nil(t, exit)
	require.Len(t, client.Writes(), 1)
	require.Equal(t, adjusted, client.Writes()[0].payload)
	m := result.Usage.SimulatedCacheCreation
	require.True(t, m.Simulated)
	require.Equal(t, 6, m.SimulatedCacheWriteTokens)
	require.Equal(t, 10, m.UpstreamInputTokens)
	require.Equal(t, 1, m.UpstreamCachedTokens)
	require.Zero(t, m.UpstreamCacheWriteTokens)
	require.Equal(t, 3, m.KeepInputTokens)
	require.Equal(t, 6, result.Usage.CacheCreationInputTokens)
}
