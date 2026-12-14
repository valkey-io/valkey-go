# valkeycompat: go-redis Compatible API Adapter

[![Go Reference](https://pkg.go.dev/badge/github.com/valkey-io/valkey-go/valkeycompat.svg)](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeycompat)

Though the native [`valkey-go`](https://github.com/valkey-io/valkey-go) command builder makes it explicit which command is sent to Valkey, teams migrating from `go-redis` or preferring a higher-level interface can use `valkeycompat`.

`valkeycompat.NewAdapter`, contributed mainly by [@418Coffee](https://github.com/418Coffee), wraps a `valkey.Client` and returns a `valkeycompat.Cmdable` interface that closely matches `go-redis`'s `Cmdable` API.

## Migrating from go-redis

For a complete, end-to-end guide covering Standalone, Cluster, Sentinel, TLS, pipelines, transactions, Pub/Sub, client-side caching, `valkeycompatrate`, `valkeycompatmock`, OpenTelemetry, Memorystore for Valkey, behavioral differences, panic sites, and direct `go-redis` v8 migration, see the **[go-redis to valkey-go Migration Guide](./MIGRATION.md)**.

## Examples

### Client-Side Caching

To use RESP3 server-assisted client-side caching with `valkeycompat`, chain `Cache(ttl)` in front of any supported read-only command:

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
)

func main() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	if err != nil {
		panic(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	if _, err := rdb.SetNX(ctx, "key", "val", time.Second).Result(); err != nil {
		panic(err)
	}

	// With client-side caching:
	res, err := rdb.Cache(time.Second).Get(ctx, "key").Result()
	if err != nil {
		panic(err)
	}
	fmt.Println(res)
}
```

### Pipeline

```go
package main

import (
	"context"
	"fmt"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
)

func main() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	if err != nil {
		panic(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	var gets []*valkeycompat.StringCmd
	_, err = rdb.Pipelined(ctx, func(pipe valkeycompat.Pipeliner) error {
		for i := range 100 {
			key := fmt.Sprintf("key%d", i)
			pipe.Set(ctx, key, i, 0)
			gets = append(gets, pipe.Get(ctx, key))
		}
		return nil
	})
	if err != nil {
		panic(err)
	}
	for _, cmd := range gets {
		fmt.Println(cmd.Val())
	}
}
```

### Transaction (`Watch` + `TxPipelined`)

```go
package main

import (
	"context"
	"errors"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
)

func main() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	if err != nil {
		panic(err)
	}
	defer client.Close()

	key := "my_counter"
	rdb := valkeycompat.NewAdapter(client)
	txf := func(tx valkeycompat.Tx) error {
		n, err := tx.Get(ctx, key).Int()
		if err != nil && !errors.Is(err, valkeycompat.Nil) {
			return err
		}
		// Committed only if the watched keys remain unchanged.
		_, err = tx.TxPipelined(ctx, func(pipe valkeycompat.Pipeliner) error {
			pipe.Set(ctx, key, n+1, 0)
			return nil
		})
		return err
	}
	for {
		err := rdb.Watch(ctx, txf, key)
		if err == nil {
			break
		}
		if errors.Is(err, valkeycompat.TxFailedErr) {
			// Optimistic lock lost. Retry if the key has been changed.
			continue
		}
		panic(err)
	}
}
```

### Pub/Sub

```go
package main

import (
	"context"
	"fmt"
	"strconv"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
)

func main() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	if err != nil {
		panic(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	pubsub := rdb.Subscribe(ctx, "mychannel1")
	defer pubsub.Close()

	go func() {
		for i := 0; ; i++ {
			if err := rdb.Publish(ctx, "mychannel1", strconv.Itoa(i)).Err(); err != nil {
				panic(err)
			}
		}
	}()
	for {
		msg, err := pubsub.ReceiveMessage(ctx)
		if err != nil {
			panic(err)
		}
		fmt.Println(msg.Channel, msg.Payload)
	}
}
```

### Lua Script

```go
package main

import (
	"context"
	"fmt"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
)

var incrBy = valkeycompat.NewScript(`
local key = KEYS[1]
local change = ARGV[1]
local value = redis.call("GET", key)
if not value then
  value = 0
end
value = value + change
redis.call("SET", key, value)
return value
`)

func main() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	if err != nil {
		panic(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	keys := []string{"my_counter"}
	values := []any{+1}
	fmt.Println(incrBy.Run(ctx, rdb, keys, values...).Int())
}
```

---

## Companion Modules

- **Rate Limiting (`go-redis/redis_rate/v10` parity):** [`valkeycompatrate`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeycompatrate) (`github.com/valkey-io/valkey-go/valkeycompatrate`)
- **Unit Test Mocking (`go-redis/redismock` parity):** [`valkeycompatmock`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeycompatmock) (`github.com/valkey-io/valkey-go/valkeycompatmock`)
- **OpenTelemetry:** [`valkeyotel`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeyotel) and [`valkeyotelgcp`](https://github.com/valkey-io/valkey-go/tree/main/valkeyotelgcp)
- **Google Cloud Memorystore:** [`valkeygcp`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeygcp)
- **Custom Hooks:** [`valkeyhook`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeyhook)
