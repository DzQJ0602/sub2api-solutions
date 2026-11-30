// Reference wiring for backend/internal/repository/gateway_cache.go
// 1. 将本方法添加到 gatewayCache，并在 GatewayCache 接口中补充同名签名：
//      CompactionProducer(ctx context.Context, group int64, digest string, observed *service.CompactionProducer) (service.CompactionProducer, error)
// 2. 在 backend/internal/service/openai_gateway_service.go 的 OpenAIGatewayService 结构体中增加字段：
//      compactionProducers compactionProducerRegistry

package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

func (c *gatewayCache) CompactionProducer(
	ctx context.Context,
	group int64,
	digest string,
	observed *service.CompactionProducer,
) (service.CompactionProducer, error) {
	key := fmt.Sprintf("openai:compaction-producer:%d:%s", group, digest)
	if observed != nil {
		raw, err := json.Marshal(observed)
		if err != nil {
			return service.CompactionProducer{}, err
		}
		// SetNX 保证首次签发归属不被后续转发覆盖
		inserted, err := c.rdb.SetNX(ctx, key, raw, time.Until(observed.Expires)).Result()
		if err != nil {
			return service.CompactionProducer{}, err
		}
		if inserted {
			return *observed, nil
		}
	}
	raw, err := c.rdb.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return service.CompactionProducer{}, nil
	}
	if err != nil {
		return service.CompactionProducer{}, err
	}
	var owner service.CompactionProducer
	err = json.Unmarshal(raw, &owner)
	return owner, err
}
