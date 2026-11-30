package service

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestCollectOpenAIEncryptedContentDigestsRaw(t *testing.T) {
	t.Parallel()

	for _, input := range []string{
		`[{"type":"reasoning","encrypted_content":"a"},{"type":"reasoning","encrypted_content":"b"}]`,
		`[{"type":"compaction","encrypted_content":"history"}]`,
		`[{"type":"reasoning","encrypted_content":"a"},{"type":"compaction_summary","encrypted_content":"history"}]`,
		`[{"type":"message","encrypted_content":"unknown"}]`,
	} {
		require.Nil(t, collectOpenAIEncryptedContentDigestsRaw([]byte(`{"input":`+input+`}`)))
	}
	require.Equal(t, []string{openAIEncryptedContentDigest("a")}, collectOpenAIEncryptedContentDigestsRaw([]byte(`{"input":[{"type":"reasoning","encrypted_content":"a"},{"type":"input_text","text":"hello"}]}`)))
	require.Nil(t, collectOpenAIEncryptedContentDigestsRaw([]byte(`{"model":"gpt-5"}`)))
}

func TestStripOpenAIInvalidEncryptedContentItems(t *testing.T) {
	t.Parallel()

	invalid := map[string]struct{}{
		openAIEncryptedContentDigest("stale-cipher"): {},
	}

	t.Run("only_strips_matching_items", func(t *testing.T) {
		t.Parallel()
		reqBody := map[string]any{
			"input": []any{
				map[string]any{"type": "reasoning", "id": "rs_1", "encrypted_content": "stale-cipher", "summary": []any{}},
				map[string]any{"type": "reasoning", "id": "rs_2", "encrypted_content": "fresh-cipher"},
				map[string]any{"type": "input_text", "text": "hello"},
			},
		}
		stripped := stripOpenAIInvalidEncryptedContentItems(reqBody, invalid)
		require.Equal(t, 1, stripped)
		input, ok := reqBody["input"].([]any)
		require.True(t, ok)
		require.Len(t, input, 3)
		first, ok := input[0].(map[string]any)
		require.True(t, ok)
		_, hasEncrypted := first["encrypted_content"]
		require.False(t, hasEncrypted, "命中项应剥离 encrypted_content")
		require.Equal(t, "rs_1", first["id"], "reasoning 骨架应保留")
		second, ok := input[1].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "fresh-cipher", second["encrypted_content"], "新密文不得误删")
	})

	t.Run("compaction_preserved", func(t *testing.T) {
		t.Parallel()
		reqBody := map[string]any{
			"input": []any{
				map[string]any{"type": "compaction", "encrypted_content": "stale-cipher"},
				map[string]any{"type": "input_text", "text": "hello"},
			},
		}
		stripped := stripOpenAIInvalidEncryptedContentItems(reqBody, invalid)
		require.Zero(t, stripped)
		input, ok := reqBody["input"].([]any)
		require.True(t, ok)
		require.Len(t, input, 2)
		first, ok := input[0].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "stale-cipher", first["encrypted_content"])
	})

	t.Run("no_hit_no_change", func(t *testing.T) {
		t.Parallel()
		reqBody := map[string]any{
			"input": []any{
				map[string]any{"type": "reasoning", "encrypted_content": "fresh-cipher"},
			},
		}
		require.Zero(t, stripOpenAIInvalidEncryptedContentItems(reqBody, invalid))
	})
}

func TestStripOpenAIInvalidEncryptedContentFromReplayItems(t *testing.T) {
	t.Parallel()

	invalid := map[string]struct{}{
		openAIEncryptedContentDigest("stale-cipher"):      {},
		openAIEncryptedContentDigest("cached-compaction"): {},
	}

	t.Run("rewrites_hit_items_and_shares_the_rest", func(t *testing.T) {
		t.Parallel()
		original := json.RawMessage(`{"type":"reasoning","id":"rs_1","encrypted_content":"stale-cipher"}`)
		clean := json.RawMessage(`{"type":"input_text","text":"hello"}`)
		compaction := json.RawMessage(`{"type":"compaction","encrypted_content":"cached-compaction"}`)
		items := []json.RawMessage{original, clean, compaction}

		next, stripped := stripOpenAIInvalidEncryptedContentFromReplayItems(items, invalid)
		require.Equal(t, 1, stripped)
		require.Len(t, next, 3, "compaction must survive even an old cached invalid digest")
		require.Same(t, &compaction[0], &next[2][0])
		var rewritten map[string]any
		require.NoError(t, json.Unmarshal(next[0], &rewritten))
		require.Equal(t, "rs_1", rewritten["id"])
		_, hasEncrypted := rewritten["encrypted_content"]
		require.False(t, hasEncrypted)
		// 未命中项正文共享；原命中项正文不被修改（整体替换语义）。
		require.Same(t, &clean[0], &next[1][0])
		require.Contains(t, string(original), "stale-cipher")
	})

	t.Run("miss_returns_original_header", func(t *testing.T) {
		t.Parallel()
		items := []json.RawMessage{json.RawMessage(`{"type":"reasoning","encrypted_content":"fresh-cipher"}`)}
		next, stripped := stripOpenAIInvalidEncryptedContentFromReplayItems(items, invalid)
		require.Zero(t, stripped)
		require.Same(t, &items[0][0], &next[0][0])
	})
}

func TestStripOpenAIInvalidEncryptedContentRaw(t *testing.T) {
	t.Parallel()

	invalid := map[string]struct{}{
		openAIEncryptedContentDigest("stale-cipher"): {},
	}
	payload := []byte(`{"model":"gpt-5","input":[
		{"type":"reasoning","id":"rs_1","encrypted_content":"stale-cipher"},
		{"type":"reasoning","id":"rs_2","encrypted_content":"fresh-cipher"},
		{"type":"input_text","text":"hello"}
	],"stream":true}`)

	stripped, count, err := stripOpenAIInvalidEncryptedContentRaw(payload, invalid)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(stripped, &decoded))
	require.Equal(t, "gpt-5", decoded["model"])
	input, ok := decoded["input"].([]any)
	require.True(t, ok)
	require.Len(t, input, 3)
	first, ok := input[0].(map[string]any)
	require.True(t, ok)
	_, hasEncrypted := first["encrypted_content"]
	require.False(t, hasEncrypted)
	second, ok := input[1].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "fresh-cipher", second["encrypted_content"])

	t.Run("miss_fast_path_returns_original", func(t *testing.T) {
		t.Parallel()
		cleanPayload := []byte(`{"input":[{"type":"reasoning","encrypted_content":"fresh-cipher"}]}`)
		unchanged, count, err := stripOpenAIInvalidEncryptedContentRaw(cleanPayload, invalid)
		require.NoError(t, err)
		require.Zero(t, count)
		require.Same(t, &cleanPayload[0], &unchanged[0], "未命中时应原样返回，不重编码")
	})
}

func TestOpenAIWSStateStoreInvalidEncryptedContentLineage(t *testing.T) {
	t.Parallel()

	t.Run("mark_get_roundtrip_with_merge", func(t *testing.T) {
		t.Parallel()
		store := NewOpenAIWSStateStore(nil)
		require.False(t, store.HasAnySessionInvalidEncryptedContent())
		require.Nil(t, store.GetSessionInvalidEncryptedContentDigests(1, "session-a"))

		store.MarkSessionInvalidEncryptedContent(1, "session-a", []string{"d1", "d2"}, time.Minute)
		store.MarkSessionInvalidEncryptedContent(1, "session-a", []string{"d2", "d3"}, time.Minute)
		require.True(t, store.HasAnySessionInvalidEncryptedContent())

		digests := store.GetSessionInvalidEncryptedContentDigests(1, "session-a")
		require.Len(t, digests, 3)
		for _, digest := range []string{"d1", "d2", "d3"} {
			require.Contains(t, digests, digest)
		}
		// 组隔离：另一组同名会话不可见。
		require.Nil(t, store.GetSessionInvalidEncryptedContentDigests(2, "session-a"))
		// 返回值是拷贝，调用方修改不得影响存储。
		digests["d4"] = struct{}{}
		require.Len(t, store.GetSessionInvalidEncryptedContentDigests(1, "session-a"), 3)
	})

	t.Run("expired_binding_not_returned", func(t *testing.T) {
		t.Parallel()
		raw := NewOpenAIWSStateStore(nil)
		raw.MarkSessionInvalidEncryptedContent(1, "session-b", []string{"d1"}, time.Minute)
		store, ok := raw.(*defaultOpenAIWSStateStore)
		require.True(t, ok)
		store.sessionInvalidEncryptedMu.Lock()
		binding := store.sessionInvalidEncrypted["1:session-b"]
		binding.expiresAt = time.Now().Add(-time.Second)
		store.sessionInvalidEncrypted["1:session-b"] = binding
		store.sessionInvalidEncryptedMu.Unlock()
		require.Nil(t, store.GetSessionInvalidEncryptedContentDigests(1, "session-b"))
	})

	t.Run("per_session_capacity_degrades_gracefully", func(t *testing.T) {
		t.Parallel()
		store := NewOpenAIWSStateStore(nil)
		oversized := make([]string, 0, openAIWSInvalidEncryptedDigestsPerSession+10)
		for i := range openAIWSInvalidEncryptedDigestsPerSession + 10 {
			oversized = append(oversized, openAIEncryptedContentDigest(fmt.Sprintf("cipher-%d", i)))
		}
		store.MarkSessionInvalidEncryptedContent(1, "session-c", oversized, time.Minute)
		digests := store.GetSessionInvalidEncryptedContentDigests(1, "session-c")
		require.Len(t, digests, openAIWSInvalidEncryptedDigestsPerSession)
	})
}

func TestNestedEncryptedPartsBlockGenericReasoningRecovery(t *testing.T) {
	for _, kind := range []string{"message", "agent_message", "function_call_output", "custom_tool_call_output"} {
		parts := openAIEncryptedPartsField(kind)
		body := []byte(fmt.Sprintf(`{"input":[{"type":"reasoning","encrypted_content":"healthy"},{"type":%q,%q:[{"type":"encrypted_content"}]}]}`, kind, parts))
		var decoded map[string]any
		require.NoError(t, json.Unmarshal(body, &decoded))
		require.True(t, openAIEncryptedRecoveryAmbiguous(decoded["input"]))
		require.Empty(t, collectOpenAIEncryptedContentDigestsRaw(body))
		require.False(t, openAICanRecoverEncryptedReasoningSSE(body))
		require.Empty(t, openAIRejectedEncryptedDigests(body, []byte(`{"code":"invalid_encrypted_content","message":"rejected"}`)))
	}
	body := []byte(`{"input":[{"type":"reasoning","encrypted_content":"healthy"}]}`)
	for _, diagnostic := range []string{"ENCRYPTED FUNCTION OUTPUT was rejected", "Bad FUNCTION OUTPUT CONTENT", "Encrypted function output content could not be decrypted or decoded."} {
		rejection := []byte(fmt.Sprintf(`{"code":"invalid_encrypted_content","message":%q}`, diagnostic))
		require.Empty(t, openAIEncryptedRecoveryKeys(body, rejection, true))
	}
}

func TestOpenAIEncryptedRedactedAttempt(t *testing.T) {
	const compaction = `{ "encrypted_content":"keep-compaction", "type":"compaction" }`
	const summary = `{ "type":"compaction_summary", "encrypted_content":"keep-summary" }`
	const block = `{"type":"encrypted_content","data":"opaque-block"}`
	const history = `[
		{"type":"reasoning","id":"rs","summary":[{"type":"summary_text","text":"remember"}],"encrypted_content":"a","content":null},
		{"type":"reasoning","encrypted_content":"b"},
		{"type":"custom_tool_call_output","call_id":"call","output":` + block + `},
		{"type":"agent_message","role":"assistant","author":"agent","encrypted_content":"keep-agent","content":[` + block + `]},
		{"role":"user","content":[{"type":"input_text","text":"before"},` + block + `]},
		` + compaction + `,` + summary + `]`
	const rejection = `{"error":{"code":" INVALID_ENCRYPTED_CONTENT ","message":" ` + openAIEncryptedErrorRedacted + ` "}}`
	body := []byte(`{"input":"outer","response":{"input":` + history + `},"type":"response.create"}`)
	original := string(body)
	retry := newOpenAIEncryptedAttemptRetry(body, []byte(rejection))
	require.NotNil(t, retry)
	require.Nil(t, retry.lineageKeys)
	require.Equal(t, "upstream rejected encrypted content before output", retry.Error())
	require.Equal(t, original, string(body))
	require.Equal(t, "outer", gjson.GetBytes(retry.body, "input").String())
	input := gjson.GetBytes(retry.body, "response.input").Array()
	require.Len(t, input, 6)
	require.Equal(t, "rs", input[0].Get("id").String())
	require.Equal(t, "remember", input[0].Get("summary.0.text").String())
	require.False(t, input[0].Get("encrypted_content").Exists())
	require.False(t, input[0].Get("content").Exists())
	require.Equal(t, "call", input[1].Get("call_id").String())
	require.Equal(t, "input_text", input[1].Get("output.0.type").String())
	require.Equal(t, openAIEncryptedToolPlaceholder, input[1].Get("output.0.text").String())
	require.Equal(t, "output_text", input[2].Get("content.0.type").String())
	require.Equal(t, "keep-agent", input[2].Get("encrypted_content").String())
	require.Equal(t, "agent", input[2].Get("author").String())
	require.Equal(t, "before", input[3].Get("content.0.text").String())
	require.Equal(t, "input_text", input[3].Get("content.1.type").String())
	require.Equal(t, compaction, input[4].Raw)
	require.Equal(t, summary, input[5].Raw)
	require.Nil(t, newOpenAIEncryptedAttemptRetry(retry.body, []byte(rejection)))
	for _, message := range []string{"The encrypted content could not be verified", "Encrypted reasoning rejected", openAIEncryptedErrorRedacted + "!"} {
		diagnostic := []byte(`{"code":"invalid_encrypted_content","message":` + quoteEncryptedCompat(t, message) + `}`)
		require.Nil(t, newOpenAIEncryptedAttemptRetry(body, diagnostic))
	}
	for _, input := range []string{
		`[{"type":"reasoning","id":"r1","encrypted_content":"a"},{"type":"reasoning","encrypted_content":"b"}]`,
		`[{"type":"reasoning","encrypted_content":null},{"role":"user","content":"hello"}]`,
		`[{"type":"reasoning","encrypted_content":"a","encrypted_content":"b"},{"role":"user","content":"hello"}]`,
		`[{"type":"agent_message","role":"assistant","encrypted_content":"opaque"}]`,
		`[{"type":"reasoning","encrypted_content":"a"},{"type":"reasoning","encrypted_content":"b"},{"role":"user"}]`,
	} {
		require.Nil(t, newOpenAIEncryptedAttemptRetry([]byte(`{"input":`+input+`}`), []byte(rejection)))
	}
	single := []byte(`{"input":{"type":"function_call_output","output":` + block + `}}`)
	one := newOpenAIEncryptedAttemptRetry(single, []byte(rejection))
	require.NotNil(t, one)
	require.Nil(t, one.lineageKeys)
	require.True(t, gjson.GetBytes(one.body, "input").IsObject())
	require.Equal(t, openAIEncryptedToolPlaceholder, gjson.GetBytes(one.body, "input.output.0.text").String())
}

func TestOpenAIEncryptedRedactedRetryKeepsNativeToolContext(t *testing.T) {
	const rejection = `{"error":{"code":"invalid_encrypted_content","message":"` + openAIEncryptedErrorRedacted + `"}}`
	for _, kind := range []string{"custom_tool_call", "mcp_tool_call", "tool_search_call", "mcp_tool_call_output", "tool_search_output", "tool_search_call_output"} {
		t.Run(kind, func(t *testing.T) {
			tool := `{"type":"` + kind + `","call_id":"call","name":"lookup"}`
			input := `{"type":"reasoning","encrypted_content":"stale"},` + tool
			output := strings.HasSuffix(kind, "_output")
			if output {
				input = `{"type":"` + kind + `","call_id":"call","output":[{"type":"encrypted_content","data":"stale"},{"type":"input_text","text":"keep"}]}`
			}
			retry := newOpenAIEncryptedAttemptRetry([]byte(`{"input":[`+input+`]}`), []byte(rejection))
			require.NotNil(t, retry)
			require.Empty(t, retry.lineageKeys)
			items := gjson.GetBytes(retry.body, "input").Array()
			require.Len(t, items, 1)
			require.Equal(t, kind, items[0].Get("type").String())
			require.Equal(t, "call", items[0].Get("call_id").String())
			if output {
				require.Equal(t, "keep", items[0].Get("output.1.text").String())
				require.Equal(t, openAIEncryptedToolPlaceholder, items[0].Get("output.0.text").String())
			} else {
				require.JSONEq(t, tool, items[0].Raw)
			}
		})
	}
}

func TestOpenAIEncryptedToolDiagnosticMessageFallback(t *testing.T) {
	const block = `{"type":"encrypted_content","data":"shared"}`
	const fresh = `{"type":"encrypted_content","data":"fresh"}`
	const before = `{"type":"input_text","text":"before"}`
	const after = `{"type":"output_text","text":"after"}`
	const rejection = `{"code":"invalid_encrypted_content","message":"` + encryptedToolDiagnostic + `"}`
	const expectedDigestInput = `{"data":"shared","type":"encrypted_content"}`
	msgKey := "msg:" + openAIEncryptedContentDigest(expectedDigestInput)
	toolKey := "tool:" + openAIEncryptedContentDigest(expectedDigestInput)
	require.Equal(t, toolKey, openAIEncryptedToolKey(map[string]any{"type": "encrypted_content", "data": "shared"}))
	for _, tc := range []struct{ name, fields, textType string }{
		{"explicit", `"type":"message","role":"user"`, "input_text"},
		{"implicit", `"role":"assistant"`, "output_text"},
		{"agent", `"type":"agent_message","role":"assistant","encrypted_content":"protected"`, "output_text"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			item := `{` + tc.fields + `,"author":"from","recipient":"to","content":[` + before + `,` + block + `,` + after + `]}`
			body := []byte(`{"input":[` + item + `]}`)
			require.True(t, hasOpenAIEncryptedReasoning(gjson.GetBytes(body, "input")))
			require.True(t, openAIRawPayloadHasInvalidEncryptedContent(body, openAIEncryptedDigestSet([]string{msgKey})))
			require.False(t, openAIRawPayloadHasInvalidEncryptedContent(body, openAIEncryptedDigestSet([]string{toolKey})))
			retry := newOpenAIEncryptedAttemptRetry(body, []byte(rejection))
			require.NotNil(t, retry)
			require.Equal(t, []string{msgKey}, retry.lineageKeys)
			got := gjson.GetBytes(retry.body, "input.0")
			require.Equal(t, tc.textType, got.Get("content.1.type").String())
			require.Equal(t, openAIEncryptedToolPlaceholder, got.Get("content.1.text").String())
			require.Equal(t, "before", got.Get("content.0.text").String())
			require.Equal(t, "after", got.Get("content.2.text").String())
			for _, field := range []string{"type", "role", "author", "recipient", "encrypted_content"} {
				require.Equal(t, gjson.Get(item, field).Raw, got.Get(field).Raw)
			}
			historical := json.RawMessage(strings.Replace(item, after, fresh, 1))
			replay, count := stripOpenAIInvalidEncryptedContentFromReplayItems([]json.RawMessage{historical}, openAIEncryptedDigestSet(retry.lineageKeys))
			require.Equal(t, 1, count)
			require.Equal(t, tc.textType, gjson.GetBytes(replay[0], "content.1.type").String())
			require.Equal(t, "fresh", gjson.GetBytes(replay[0], "content.2.data").String())
			require.Equal(t, "shared", gjson.GetBytes(historical, "content.1.data").String())
		})
	}
	for _, kind := range []string{"function_call_output", "custom_tool_call_output", "mcp_tool_call_output", "tool_search_output", "tool_search_call_output"} {
		for _, output := range []string{block, "[" + block + "]"} {
			body := []byte(`{"input":[{"role":"user","content":[` + block + `]},{"type":"` + kind + `","output":` + output + `}]}`)
			retry := newOpenAIEncryptedAttemptRetry(body, []byte(rejection))
			require.NotNil(t, retry, kind)
			require.Equal(t, []string{toolKey}, retry.lineageKeys)
			require.Equal(t, "shared", gjson.GetBytes(retry.body, "input.0.content.0.data").String())
			require.Equal(t, openAIEncryptedToolPlaceholder, gjson.GetBytes(retry.body, "input.1.output.0.text").String())
		}
	}
}
