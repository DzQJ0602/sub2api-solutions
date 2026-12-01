// Reference wiring for account Extra validation and Redis scheduler cache projection:
// 1. backend/internal/repository/scheduler_cache.go (filterSchedulerExtra whitelist)
// 2. backend/internal/repository/account_repo.go (Create, updateAccount, UpdateExtra, BulkUpdate)
// 3. backend/internal/repository/account_codex_snapshot.go (UpdateCodexUsageSnapshot)
// 4. backend/internal/service/admin_account.go (CreateAccount, UpdateAccount, BulkUpdateAccounts)

package wiring

import (
	"context"
	"maps"
)

// CacheSimulationExtraKeys lists the two account Extra keys preserved in Redis scheduler caches.
var CacheSimulationExtraKeys = []string{
	"openai_simulate_cache_creation",
	"openai_simulate_cache_creation_keep_input",
}

// FilterSchedulerExtraCacheSimulationKeys copies simulation keys into the Redis scheduler projection.
func FilterSchedulerExtraCacheSimulationKeys(dst, src map[string]any) map[string]any {
	if dst == nil {
		dst = make(map[string]any)
	}
	for _, key := range CacheSimulationExtraKeys {
		if v, ok := src[key]; ok {
			dst[key] = v
		}
	}
	return dst
}

// AccountExtraValidator defines the service validation callback consumed by repository and admin layers.
type AccountExtraValidator interface {
	NormalizeCacheSimulationExtra(extra map[string]any) (map[string]any, error)
}

// ValidateBulkUpdateExtra enforces type and range checks on bulk-updated account Extra maps.
func ValidateBulkUpdateExtra(
	_ context.Context,
	v AccountExtraValidator,
	updatesExtra map[string]any,
) (map[string]any, error) {
	if v == nil || len(updatesExtra) == 0 {
		return updatesExtra, nil
	}
	return v.NormalizeCacheSimulationExtra(maps.Clone(updatesExtra))
}
