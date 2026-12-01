// [OSS / 开源脱敏版] 私有上游域名与 IP 已替换为 RFC 2606/5737 占位符。
// 接入自有环境时，请按实际渠道类型修改 incompatibleOpenAICompaction() 中的域名匹配规则。

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// CompactionProducer contains only verified response metadata. The encrypted
// checkpoint never leaves the request/response buffer for storage.
type CompactionProducer struct {
	AccountID int64
	Host      string
	Expires   time.Time
}

type compactionProducerCache interface {
	CompactionProducer(context.Context, int64, string, *CompactionProducer) (CompactionProducer, error)
}

type compactionProducerKey struct {
	group  int64
	digest string
}
type compactionProducerRegistry struct {
	sync.Mutex
	entries map[compactionProducerKey]CompactionProducer
}

func (s *OpenAIGatewayService) compactionProducer(ctx context.Context, group int64, ciphertext string, observed *CompactionProducer) CompactionProducer {
	return s.compactionProducerByDigest(ctx, group, openAIEncryptedContentDigest(ciphertext), observed)
}

func (s *OpenAIGatewayService) compactionProducerByDigest(ctx context.Context, group int64, digest string, observed *CompactionProducer) CompactionProducer {
	if s == nil {
		return CompactionProducer{}
	}
	key := compactionProducerKey{group, digest}
	registry := &s.compactionProducers
	registry.Lock()
	entry := registry.entries[key]
	registry.Unlock()
	if entry.Expires.After(time.Now()) {
		return entry
	}
	if shared, ok := s.cache.(compactionProducerCache); ok {
		ctx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
		defer cancel()
		authoritative, err := shared.CompactionProducer(ctx, group, key.digest, observed)
		if err == nil {
			entry = authoritative
		} else if observed != nil {
			entry = *observed
		} else {
			return CompactionProducer{}
		}
	} else if observed != nil {
		entry = *observed
	} else {
		return CompactionProducer{}
	}
	if entry.AccountID == 0 || !entry.Expires.After(time.Now()) {
		return CompactionProducer{}
	}
	registry.Lock()
	defer registry.Unlock()
	if existing := registry.entries[key]; existing.Expires.After(time.Now()) {
		return existing
	}
	if registry.entries == nil {
		registry.entries = make(map[compactionProducerKey]CompactionProducer)
	}
	if _, exists := registry.entries[key]; !exists && len(registry.entries) >= openAIWSStateStoreMaxEntriesPerMap {
		for old := range registry.entries {
			delete(registry.entries, old)
			break
		}
	}
	registry.entries[key] = entry
	return entry
}

func compactionProducerHost(a *Account) string {
	u, err := url.Parse(a.GetOpenAIBaseURL())
	if err != nil {
		return ""
	}
	return strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
}

func (s *OpenAIGatewayService) observeOpenAICompaction(ctx context.Context, group int64, a *Account, payload []byte, event string) {
	if a == nil || a.ID <= 0 || !mayContainOpenAIEncryptedContent(payload) {
		return
	}
	ev := strings.TrimSpace(event)
	if ev == "" {
		ev = strings.TrimSpace(gjson.GetBytes(payload, "type").String())
	}
	var items []gjson.Result
	switch ev {
	case "response.output_item.added", "response.output_item.done":
		items = []gjson.Result{gjson.GetBytes(payload, "item")}
	case "response.completed", "response.done", "response.incomplete", "response.in_progress":
		items = gjson.GetBytes(payload, "response.output").Array()
	case "":
		if out := gjson.GetBytes(payload, "output"); out.IsArray() {
			items = out.Array()
		} else if respOut := gjson.GetBytes(payload, "response.output"); respOut.IsArray() {
			items = respOut.Array()
		}
	default:
		return
	}
	for _, item := range items {
		if !isOpenAICompactionItemKind(item.Get("type").String()) {
			continue
		}
		ec := item.Get("encrypted_content")
		if ec.Type != gjson.String || !isStructurallyValidCompactionEncryptedContent(ec.Str) {
			continue
		}
		s.compactionProducer(ctx, group, ec.Str, &CompactionProducer{AccountID: a.ID, Host: compactionProducerHost(a), Expires: time.Now().Add(24 * time.Hour)})
	}
}

func (s *OpenAIGatewayService) observeBufferedOpenAICompactions(ctx context.Context, group int64, a *Account, body []byte) {
	if !mayContainOpenAIEncryptedContent(body) {
		return
	}
	if !bodyHasSSEFraming(body) {
		s.observeOpenAICompaction(ctx, group, a, body, "")
		return
	}
	forEachOpenAISSEFrame(string(body), func(event string, data []byte) { s.observeOpenAICompaction(ctx, group, a, data, event) })
}

func isNativeOpenAIFernetCompactionCiphertext(ec string) bool { return strings.HasPrefix(ec, "gAAAAA") }

type rawJSONCompactionScanFrame struct {
	delim        rune
	expectKey    bool
	lastKey      string
	isRoot       bool
	isResponse   bool
	isInputArray bool
	isInputItem  bool
}

func rawBodyLikelyHasCompactionItem(body []byte) bool {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	stack := make([]rawJSONCompactionScanFrame, 0, 8)
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return false
		}
		if err != nil {
			return bytes.Contains(body, []byte("compaction")) || bytes.Contains(body, []byte(`\u`))
		}
		if len(stack) == 0 {
			if d, ok := tok.(json.Delim); ok && d == '{' {
				stack = append(stack, rawJSONCompactionScanFrame{delim: '{', expectKey: true, isRoot: true})
			} else {
				return false
			}
			continue
		}
		top := &stack[len(stack)-1]
		if top.delim == '{' {
			if top.expectKey {
				if d, ok := tok.(json.Delim); ok && d == '}' {
					stack = stack[:len(stack)-1]
					continue
				}
				keyStr, ok := tok.(string)
				if !ok {
					return true
				}
				top.lastKey = keyStr
				top.expectKey = false
				continue
			}
			k := top.lastKey
			isRootOrResp := top.isRoot || top.isResponse
			isInputItem := top.isInputItem
			top.expectKey = true
			if d, ok := tok.(json.Delim); ok {
				switch d {
				case '{':
					stack = append(stack, rawJSONCompactionScanFrame{
						delim:       '{',
						expectKey:   true,
						isResponse:  top.isRoot && k == "response",
						isInputItem: isRootOrResp && k == "input",
					})
				case '[':
					stack = append(stack, rawJSONCompactionScanFrame{
						delim:        '[',
						isInputArray: isRootOrResp && k == "input",
					})
				}
				continue
			}
			if isInputItem && k == "type" {
				if s, ok := tok.(string); ok && isOpenAICompactionItemKind(s) {
					return true
				}
			}
			continue
		}
		// top.delim == '['
		if d, ok := tok.(json.Delim); ok {
			switch d {
			case ']':
				stack = stack[:len(stack)-1]
			case '{':
				stack = append(stack, rawJSONCompactionScanFrame{
					delim:       '{',
					expectKey:   true,
					isInputItem: top.isInputArray,
				})
			case '[':
				stack = append(stack, rawJSONCompactionScanFrame{delim: '['})
			}
		}
	}
}

func isCompactionCipherTokenChars(s string, allowPunc bool) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlnum := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		isB64 := c == '+' || c == '/' || c == '-' || c == '_' || c == '='
		isExtra := allowPunc && (c == ':' || c == '.')
		if !isAlnum && !isB64 && !isExtra {
			return false
		}
	}
	return true
}

const openAINativeCompactionCiphertextMinLen = 98

func isStructurallyValidCompactionEncryptedContent(ec string) bool {
	if ec == "" || strings.TrimSpace(ec) != ec || len(ec) < 8 {
		return false
	}
	switch strings.ToLower(ec) {
	case "null", "true", "false", "undefined", "none", "nil", "nan", "error", "invalid", "redacted", "placeholder":
		return false
	}
	if strings.HasPrefix(ec, "gAAAAA") {
		// The shortest Fernet token is 73 bytes: 98 base64url characters before padding.
		return len(strings.TrimRight(ec, "=")) >= openAINativeCompactionCiphertextMinLen && isCompactionCipherTokenChars(ec, false)
	}
	if strings.HasPrefix(ec, "c2c:") {
		rest := strings.TrimPrefix(ec, "c2c:")
		ver, payload, ok := strings.Cut(rest, ":")
		return ok && strings.HasPrefix(ver, "v") && len(ver) >= 2 && len(payload) >= 3 &&
			isCompactionCipherTokenChars(ver, true) && isCompactionCipherTokenChars(payload, true)
	}
	if strings.HasPrefix(ec, "siwc-compact") {
		payload := strings.TrimPrefix(ec, "siwc-compact")
		return len(payload) >= 1 && isCompactionCipherTokenChars(payload, true)
	}
	if ec[0] == ':' || ec[0] == '.' || ec[len(ec)-1] == ':' || ec[len(ec)-1] == '.' {
		return false
	}
	return isCompactionCipherTokenChars(ec, true)
}

func incompatibleOpenAICompaction(a *Account, host, ec string) bool {
	if !isStructurallyValidCompactionEncryptedContent(ec) {
		return true
	}
	if a == nil || a.Platform != PlatformOpenAI {
		return true
	}
	siwc := strings.HasPrefix(ec, "siwc-compact")
	siwcHost := host == "relay-siwc.example.com" || strings.HasSuffix(host, ".relay-siwc.example.com")
	if siwc || siwcHost {
		return siwc != siwcHost
	}
	c2c := strings.HasPrefix(ec, "c2c:")
	c2cHost := host == "relay-c2c-a.example.com" || strings.HasSuffix(host, ".relay-c2c-a.example.com") || host == "relay-c2c-b.example.com" || strings.HasSuffix(host, ".relay-c2c-b.example.com")
	if c2c || c2cHost {
		return c2c != c2cHost
	}
	if a.IsOpenAIOAuthLike() || host == "" || host == "api.openai.com" || host == "relay-native-a.example.com" || host == "relay-native-b.example.com" || host == "relay-native-c.example.com" || host == "198.51.100.43" {
		return !isNativeOpenAIFernetCompactionCiphertext(ec)
	}
	return false
}

type openAICompactionWire struct {
	ambiguous         bool
	forceIncompatible bool
	lineage           func() string
}

func rejectedCompactionKey(lineage, cmpKey string) string {
	return "openai:compaction-rejected:" + openAIEncryptedContentDigest(lineage) + ":" + cmpKey
}

var errCompactionHistory = errors.New("resend the continuation with unambiguous input and visible conversation history or a compaction summary")

func (s *OpenAIGatewayService) prepareOpenAICompactionPlanAPreflight(ctx context.Context, groupID int64, account *Account, body []byte, wire openAICompactionWire) ([]byte, int, error) {
	if account == nil || !isOpenAICompactionPlanAEnabled(groupID) || len(body) == 0 {
		return body, 0, nil
	}
	if !bytes.Contains(body, []byte("compaction")) && !bytes.Contains(body, []byte(`\u`)) {
		return body, 0, nil
	}
	if wire.ambiguous || !openAIEncryptedJSONUnambiguous(body) {
		if rawBodyLikelyHasCompactionItem(body) {
			return body, 0, errCompactionHistory
		}
		return body, 0, nil
	}
	input := openAIRequestPayloadView(body).Get("input")
	items := input.Array()
	if input.IsObject() {
		items = []gjson.Result{input}
	}
	foreign := map[string]bool{}
	hasInvalidCompaction := false
	keptSet := map[string]struct{}{}
	degradedSet := map[string]struct{}{}
	visible := false
	host := compactionProducerHost(account)
	for _, item := range items {
		if !isOpenAICompactionItemKind(item.Get("type").String()) {
			visible = visible || openAIEncryptedRetryContextItem(item)
			continue
		}
		ec := item.Get("encrypted_content")
		if ec.Type != gjson.String || !isStructurallyValidCompactionEncryptedContent(ec.Str) {
			hasInvalidCompaction = true
			if ec.Type == gjson.String && ec.Str != "" {
				foreign[ec.Str] = true
			}
			visible = visible || extractOpenAICompactionSummaryText(item.Get("summary").Value()) != ""
			continue
		}
		producer := s.compactionProducer(ctx, groupID, ec.Str, nil)
		incompatible := incompatibleOpenAICompaction(account, host, ec.Str)
		if producer.AccountID > 0 {
			// The checkpoint belongs to the upstream that minted it: the same account
			// still pointing at the same host. A changed base URL is a different upstream.
			incompatible = producer.AccountID != account.ID || producer.Host != host
		} else if !incompatible && s.cache != nil && wire.lineage != nil {
			if lineage := wire.lineage(); lineage != "" {
				lookup, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
				rejected, _ := s.cache.GetSessionAccountID(lookup, groupID, rejectedCompactionKey(lineage, openAICompactionLineageKey(ec.Str)))
				cancel()
				incompatible = rejected > 0
			}
		}
		if wire.forceIncompatible {
			incompatible = true
		}
		if !incompatible {
			if dg := openAIEncryptedContentDigest(ec.Str); len(dg) >= 12 {
				keptSet[dg[:12]] = struct{}{}
			}
			visible = true
			continue
		}
		foreign[ec.Str] = true
		visible = visible || extractOpenAICompactionSummaryText(item.Get("summary").Value()) != ""
	}
	if len(foreign) == 0 && !hasInvalidCompaction {
		return body, 0, nil
	}
	if !visible {
		return body, 0, errCompactionHistory
	}
	prev := strings.TrimSpace(openAIRequestPayloadView(body).Get("previous_response_id").String())
	if prev != "" {
		sameOwnerPrev := false
		if state := s.getOpenAIWSStateStore(); state != nil {
			if id, _ := state.GetResponseAccount(ctx, groupID, prev); id == account.ID && account.ID > 0 {
				sameOwnerPrev = true
			}
		}
		if !sameOwnerPrev {
			path := strings.TrimSuffix(openAIEncryptedRawInputPath(body), "input") + "previous_response_id"
			next, err := sjson.DeleteBytes(body, path)
			if err != nil {
				return body, 0, errCompactionHistory
			}
			body = next
		}
	}
	// Strip optional tool data before orphan outputs can be flattened to text.
	if scrubbed := openAIRedactedEncryptedAttemptWithPlanA(body, true); scrubbed != nil {
		body = scrubbed.body
	}
	next, n := degradePreflightOpenAICompactionsInBody(body, func(item gjson.Result) bool {
		ec := item.Get("encrypted_content")
		if ec.Type != gjson.String || !isStructurallyValidCompactionEncryptedContent(ec.Str) {
			rawDigestSrc := item.Raw
			if ec.Type == gjson.String && ec.Str != "" {
				rawDigestSrc = ec.Str
			}
			if dg := openAIEncryptedContentDigest(rawDigestSrc); len(dg) >= 12 {
				degradedSet[dg[:12]] = struct{}{}
			}
			return true
		}
		if !foreign[ec.Str] {
			return false
		}
		if dg := openAIEncryptedContentDigest(ec.Str); len(dg) >= 12 {
			degradedSet[dg[:12]] = struct{}{}
		}
		return true
	})
	if n == 0 {
		return body, 0, errCompactionHistory
	}
	keptDigests := make([]string, 0, len(keptSet))
	for k := range keptSet {
		keptDigests = append(keptDigests, k)
	}
	sort.Strings(keptDigests)
	degradedDigests := make([]string, 0, len(degradedSet))
	for k := range degradedSet {
		degradedDigests = append(degradedDigests, k)
	}
	sort.Strings(degradedDigests)
	logOpenAICompactionPlanAWithDigests("preflight_foreign_compaction_degrade", groupID, account.ID, n, keptDigests, degradedDigests)
	return next, n, nil
}

// A producer observation is stronger than an older session rejection. Filter
// shared and replay lineage alike before either can rewrite a same-owner turn.
func (s *OpenAIGatewayService) protectOwnedCompactionLineage(ctx context.Context, group, account int64, invalid map[string]struct{}) map[string]struct{} {
	if len(invalid) == 0 || !isOpenAICompactionPlanAEnabled(group) {
		return invalid
	}
	lookup, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	var filtered map[string]struct{}
	for key := range invalid {
		digest, cmp := strings.CutPrefix(key, "cmp:")
		if !cmp || s.compactionProducerByDigest(lookup, group, digest, nil).AccountID != account {
			continue
		}
		if filtered == nil {
			filtered = make(map[string]struct{}, len(invalid))
			for k := range invalid {
				filtered[k] = struct{}{}
			}
		}
		delete(filtered, key)
	}
	if filtered != nil {
		return filtered
	}
	return invalid
}
