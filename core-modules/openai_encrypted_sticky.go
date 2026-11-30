package service

import (
	"bytes"
	"context"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/responsesview"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

type openAIEncryptedReasoningAffinityKey struct{}

// WithOpenAIEncryptedReasoningAffinity marks a Responses admission once, before
// account selection so full-slot waits use the account that owns the ciphertext.
func WithOpenAIEncryptedReasoningAffinity(ctx context.Context, body []byte) context.Context {
	return context.WithValue(ctx, openAIEncryptedReasoningAffinityKey{}, hasOpenAIEncryptedReasoning(openAIRequestPayloadView(body).Get("input")))
}

// WithOpenAIEncryptedReasoningAffinityForGroup applies group-gated Plan A sticky
// classification (e.g. top-level custom_tool_call encrypted_content) without
// changing scheduling behavior for non-grayscale groups.
func WithOpenAIEncryptedReasoningAffinityForGroup(ctx context.Context, groupID *int64, body []byte) context.Context {
	var gid int64
	if groupID != nil {
		gid = *groupID
	}
	return context.WithValue(ctx, openAIEncryptedReasoningAffinityKey{}, hasOpenAIEncryptedReasoningForGroup(gid, openAIRequestPayloadView(body).Get("input")))
}

// WithOpenAIEncryptedReasoningAffinityForRequest reads the validated HTTP input
// synchronously. Only the affinity flag survives in the scheduling context.
func WithOpenAIEncryptedReasoningAffinityForRequest(ctx context.Context, c *gin.Context, body []byte) context.Context {
	gid := getOpenAIGroupIDFromContext(c)
	raw, present, indexed := responsesview.Raw(c, body, "input")
	if !indexed {
		return context.WithValue(ctx, openAIEncryptedReasoningAffinityKey{}, hasOpenAIEncryptedReasoningForGroup(gid, openAIRequestPayloadView(body).Get("input")))
	}
	// Envelope-shaped requests use the same payload view as WS admission.
	if _, envelope, _ := responsesview.Raw(c, body, "response"); envelope {
		return context.WithValue(ctx, openAIEncryptedReasoningAffinityKey{}, hasOpenAIEncryptedReasoningForGroup(gid, openAIRequestPayloadView(body).Get("input")))
	}
	found := false
	// A nested block may spell its type value with a Unicode escape.
	if present && (raw[0] == '[' || raw[0] == '{') && mayContainOpenAIEncryptedContent(raw) {
		found = hasOpenAIEncryptedReasoningForGroup(gid, parseRawJSONView(raw))
	}
	return context.WithValue(ctx, openAIEncryptedReasoningAffinityKey{}, found)
}

func mayContainOpenAIEncryptedContent(raw []byte) bool {
	return bytes.Contains(raw, []byte(`"encrypted_function_args"`)) || bytes.Contains(raw, []byte(`"encrypted_content"`)) || bytes.Contains(raw, []byte(`\u`))
}

// OpenAIEncryptedReasoningAffinity reports whether this admission carries account-bound ciphertext.
func OpenAIEncryptedReasoningAffinity(ctx context.Context) bool {
	return ctx != nil && ctx.Value(openAIEncryptedReasoningAffinityKey{}) == true
}

func openAIEncryptedPartsField(kind string) string {
	switch kind {
	case "message", "agent_message":
		return "content"
	case "function_call_output", "custom_tool_call_output", "mcp_tool_call_output", "tool_search_output", "tool_search_call_output":
		return "output"
	}
	return ""
}

func hasOpenAIEncryptedPart(item gjson.Result, field string) bool {
	if field == "" {
		role := item.Get("role")
		if item.Get("type").Exists() || role.Type != gjson.String || strings.TrimSpace(role.Str) == "" {
			return false
		}
		field = "content"
	}
	parts := item.Get(field)
	if field == "output" && parts.IsObject() {
		return parts.Get("type").String() == "encrypted_content"
	}
	if !parts.IsArray() {
		return false
	}
	found := false
	parts.ForEach(func(_, part gjson.Result) bool {
		found = part.Get("type").String() == "encrypted_content"
		return !found
	})
	return found
}

func hasOpenAIEncryptedReasoning(input gjson.Result) bool {
	return hasOpenAIEncryptedReasoningForGroup(0, input)
}

func hasOpenAIEncryptedReasoningForGroup(groupID int64, input gjson.Result) bool {
	planA := isOpenAICompactionPlanAEnabled(groupID)
	encrypted := func(item gjson.Result) bool {
		if planA && hasOpenAIOptionalCipher(item) {
			return true
		}
		kind := item.Get("type").String()
		switch kind {
		case "reasoning", "compaction", "compaction_summary", "agent_message":
			if e := item.Get("encrypted_content"); e.Type == gjson.String && e.String() != "" {
				return true
			}
		case "custom_tool_call":
			if planA {
				if e := item.Get("encrypted_content"); e.Type == gjson.String && e.String() != "" {
					return true
				}
			}
		}
		return hasOpenAIEncryptedPart(item, openAIEncryptedPartsField(kind))
	}
	if input.IsObject() {
		return encrypted(input)
	}
	found := false
	if input.IsArray() {
		input.ForEach(func(_, item gjson.Result) bool {
			found = encrypted(item)
			return !found
		})
	}
	return found
}
