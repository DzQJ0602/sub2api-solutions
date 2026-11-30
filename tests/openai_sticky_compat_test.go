package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/stretchr/testify/require"
)

func TestGetStickySessionAccountID_FallbackToLegacyKey(t *testing.T) {
	beforeFallbackTotal, beforeFallbackHit, _ := openAIStickyCompatStats()

	cache := &stubGatewayCache{
		sessionBindings: map[string]int64{
			"openai:legacy-hash": 42,
		},
	}
	svc := &OpenAIGatewayService{
		cache: cache,
		cfg: &config.Config{
			Gateway: config.GatewayConfig{
				OpenAIWS: config.GatewayOpenAIWSConfig{
					SessionHashReadOldFallback: true,
				},
			},
		},
	}

	ctx := withOpenAILegacySessionHash(context.Background(), "legacy-hash")
	accountID, err := svc.getStickySessionAccountID(ctx, nil, "new-hash")
	require.NoError(t, err)
	require.Equal(t, int64(42), accountID)

	afterFallbackTotal, afterFallbackHit, _ := openAIStickyCompatStats()
	require.Equal(t, beforeFallbackTotal+1, afterFallbackTotal)
	require.Equal(t, beforeFallbackHit+1, afterFallbackHit)
}

func TestSetStickySessionAccountID_DualWriteOldEnabled(t *testing.T) {
	_, _, beforeDualWriteTotal := openAIStickyCompatStats()

	cache := &stubGatewayCache{sessionBindings: map[string]int64{}}
	svc := &OpenAIGatewayService{
		cache: cache,
		cfg: &config.Config{
			Gateway: config.GatewayConfig{
				OpenAIWS: config.GatewayOpenAIWSConfig{
					SessionHashDualWriteOld: true,
				},
			},
		},
	}

	ctx := withOpenAILegacySessionHash(context.Background(), "legacy-hash")
	err := svc.setStickySessionAccountID(ctx, nil, "new-hash", 9, openaiStickySessionTTL)
	require.NoError(t, err)
	require.Equal(t, int64(9), cache.sessionBindings["openai:new-hash"])
	require.Equal(t, int64(9), cache.sessionBindings["openai:legacy-hash"])

	_, _, afterDualWriteTotal := openAIStickyCompatStats()
	require.Equal(t, beforeDualWriteTotal+1, afterDualWriteTotal)
}

func TestSetStickySessionAccountID_DualWriteOldDisabled(t *testing.T) {
	cache := &stubGatewayCache{sessionBindings: map[string]int64{}}
	svc := &OpenAIGatewayService{
		cache: cache,
		cfg: &config.Config{
			Gateway: config.GatewayConfig{
				OpenAIWS: config.GatewayOpenAIWSConfig{
					SessionHashDualWriteOld: false,
				},
			},
		},
	}

	ctx := withOpenAILegacySessionHash(context.Background(), "legacy-hash")
	err := svc.setStickySessionAccountID(ctx, nil, "new-hash", 9, openaiStickySessionTTL)
	require.NoError(t, err)
	require.Equal(t, int64(9), cache.sessionBindings["openai:new-hash"])
	_, exists := cache.sessionBindings["openai:legacy-hash"]
	require.False(t, exists)
}

func TestSnapshotOpenAICompatibilityFallbackMetrics(t *testing.T) {
	before := SnapshotOpenAICompatibilityFallbackMetrics()

	ctx := context.WithValue(context.Background(), ctxkey.ThinkingEnabled, true)
	_, _ = ThinkingEnabledFromContext(ctx)

	after := SnapshotOpenAICompatibilityFallbackMetrics()
	require.GreaterOrEqual(t, after.MetadataLegacyFallbackTotal, before.MetadataLegacyFallbackTotal+1)
	require.GreaterOrEqual(t, after.MetadataLegacyFallbackThinkingEnabledTotal, before.MetadataLegacyFallbackThinkingEnabledTotal+1)
}

type recordingTenantStickyCache struct {
	*schedulerTestGatewayCache
	reads, refreshes []string
	readErr          error
}

func (c *recordingTenantStickyCache) GetSessionAccountID(ctx context.Context, groupID int64, hash string) (int64, error) {
	c.reads = append(c.reads, hash)
	if c.readErr != nil {
		return 0, c.readErr
	}
	return c.schedulerTestGatewayCache.GetSessionAccountID(ctx, groupID, hash)
}

func (c *recordingTenantStickyCache) RefreshSessionTTL(_ context.Context, _ int64, hash string, _ time.Duration) error {
	c.refreshes = append(c.refreshes, hash)
	return nil
}

func TestTenantStickyBindingsAndReadOnlyMigration(t *testing.T) {
	parent := "tenant-parent"
	hash, legacy := deriveOpenAISessionHashes(parent)
	cache := &recordingTenantStickyCache{schedulerTestGatewayCache: &schedulerTestGatewayCache{sessionBindings: map[string]int64{
		"openai:" + hash: 90, "openai:" + legacy: 91,
	}}}
	svc := &OpenAIGatewayService{cache: cache}
	ctx := withOpenAILegacySessionHash(context.Background(), legacy)
	a := WithOpenAIStickyAPIKeyID(ctx, 100)
	b := WithOpenAIStickyAPIKeyID(ctx, 200)
	encrypted := WithOpenAIEncryptedReasoningAffinity(b, []byte(`{"input":{"type":"agent_message","encrypted_content":"history"}}`))
	id, err := svc.getStickySessionAccountID(a, nil, hash)
	require.NoError(t, err)
	require.EqualValues(t, 90, id)
	require.Equal(t, []string{"openai:k100:" + hash, "openai:" + hash}, cache.reads)
	cache.reads = nil
	_, err = svc.getStickySessionAccountID(encrypted, nil, hash)
	require.ErrorIs(t, err, ErrStickySessionNotFound)
	require.Equal(t, []string{"openai:k200:" + hash}, cache.reads)
	cache.reads = nil
	t.Setenv("OPENAI_STICKY_ENCRYPTED_LEGACY_READ_GRACE", "true")
	id, err = svc.getStickySessionAccountID(encrypted, nil, hash)
	require.NoError(t, err)
	require.EqualValues(t, 90, id)
	require.Equal(t, []string{"openai:k200:" + hash, "openai:" + hash}, cache.reads)
	t.Setenv("OPENAI_STICKY_ENCRYPTED_LEGACY_READ_GRACE", "")
	cache.reads = nil
	cache.readErr = errors.New("cache unavailable")
	_, err = svc.getStickySessionAccountID(a, nil, hash)
	require.ErrorIs(t, err, cache.readErr)
	require.Equal(t, []string{"openai:k100:" + hash}, cache.reads)
	cache.readErr = nil
	require.NoError(t, svc.setStickySessionAccountID(a, nil, hash, 10, openaiStickySessionTTL))
	require.NoError(t, svc.setStickySessionAccountID(b, nil, hash, 20, openaiStickySessionTTL))
	id, err = svc.getStickySessionAccountID(encrypted, nil, hash)
	require.NoError(t, err)
	require.EqualValues(t, 20, id)
	require.NoError(t, svc.refreshStickySessionTTL(b, nil, hash, openaiStickySessionTTL))
	require.Equal(t, []string{"openai:k200:" + hash}, cache.refreshes)
	require.NoError(t, svc.deleteStickySessionAccountID(b, nil, hash))
	require.Equal(t, map[string]int64{
		"openai:" + hash: 90, "openai:" + legacy: 91, "openai:k100:" + hash: 10,
	}, cache.sessionBindings)
	child := guardianAffinityTestContext(t, "gpt-6.2-astra", "collab", parent, "")
	require.EqualValues(t, 10, svc.resolveOpenAIGuardianParentAccountID(WithOpenAIStickyAPIKeyID(child, 100), nil))
	child = WithOpenAIEncryptedReasoningAffinity(WithOpenAIStickyAPIKeyID(child, 200), []byte(`{"input":{"type":"message","content":[{"type":"encrypted_content"}]}}`))
	require.Zero(t, svc.resolveOpenAIGuardianParentAccountID(child, nil))
}
