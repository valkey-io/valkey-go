package valkeycompat_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
)

func Example_migrationQuickStart() {
	ctx := context.Background()

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{"127.0.0.1:6379"},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	var rdb valkeycompat.Cmdable = valkeycompat.NewAdapter(client)

	if err := rdb.Set(ctx, "greeting", "hello valkey", time.Hour).Err(); err != nil {
		log.Fatal(err)
	}

	val, err := rdb.Get(ctx, "greeting").Result()
	if errors.Is(err, valkeycompat.Nil) {
		fmt.Println("key does not exist")
		return
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(val)
}

func Example_migrationCluster() {
	ctx := context.Background()

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{"10.0.0.10:6379", "10.0.0.11:6379"},
		ShuffleInit: true,
		ClusterOption: valkey.ClusterOption{
			ShardsRefreshInterval: 10 * time.Second,
			MaxMovedRedirections:  8,
			PreferClusterShards:   true,
		},
		EnableReplicaAZInfo: true,
		SendToReplicas: func(cmd valkey.Completed) bool {
			return cmd.IsReadOnly()
		},
		ReadNodeSelector: valkey.AZAffinityNodeSelector("us-central1-a"),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	err = rdb.ForEachMaster(ctx, func(ctx context.Context, shard valkeycompat.Cmdable) error {
		return shard.Ping(ctx).Err()
	})
	if err != nil {
		log.Fatal(err)
	}
}

func Example_migrationSentinel() {
	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{"10.0.0.21:26379", "10.0.0.22:26379", "10.0.0.23:26379"},
		Username:    "app-user",
		Password:    "valkey-password",
		Sentinel: valkey.SentinelOption{
			MasterSet:               "mymaster",
			Username:                "sentinel-user",
			Password:                "sentinel-password",
			TopologyRefreshInterval: 5 * time.Second,
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	_ = rdb.Ping(context.Background()).Err()
}

func Example_migrationTLS() {
	pemBytes, err := os.ReadFile("/etc/valkey/server-ca.pem")
	if err != nil {
		log.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pemBytes) {
		log.Fatal("server-ca.pem holds no valid certificates")
	}

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{"10.0.0.15:6379"},
		TLSConfig: &tls.Config{
			RootCAs:    roots,
			MinVersion: tls.VersionTLS12,
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	_ = rdb.Ping(context.Background()).Err()
}

func Example_migrationPipeline() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)

	var getCmds []*valkeycompat.StringCmd
	_, err = rdb.Pipelined(ctx, func(pipe valkeycompat.Pipeliner) error {
		for i := range 10 {
			key := fmt.Sprintf("item:%d", i)
			pipe.Set(ctx, key, i, time.Minute)
			getCmds = append(getCmds, pipe.Get(ctx, key))
		}
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, cmd := range getCmds {
		fmt.Println(cmd.Val())
	}
}

func Example_migrationWatch() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	key := "account:balance"

	txf := func(tx valkeycompat.Tx) error {
		n, err := tx.Get(ctx, key).Int()
		if err != nil && !errors.Is(err, valkeycompat.Nil) {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(pipe valkeycompat.Pipeliner) error {
			pipe.Set(ctx, key, n+1, 0)
			return nil
		})
		return err
	}

	for range 5 {
		err := rdb.Watch(ctx, txf, key)
		if err == nil {
			return
		}
		if errors.Is(err, valkeycompat.TxFailedErr) {
			continue
		}
		log.Fatal(err)
	}
}

func Example_migrationClientSideCache() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress:       []string{"127.0.0.1:6379"},
		CacheSizeEachConn: 64 << 20,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	val, err := rdb.Cache(time.Minute).Get(ctx, "feature:flags").Result()
	if err != nil && !errors.Is(err, valkeycompat.Nil) {
		log.Fatal(err)
	}
	fmt.Println(val)
}

func Example_migrationSetIFEQAndScan() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)

	// Conditional update using Valkey 8.1+ SET ... IFEQ:
	if err := rdb.SetIFEQ(ctx, "lock:job", "worker-2", "worker-1", time.Minute).Err(); err != nil && !errors.Is(err, valkeycompat.Nil) {
		log.Fatal(err)
	}

	// Scan typed values (including net.IP and encoding.BinaryUnmarshaler):
	var ip net.IP
	if err := rdb.Get(ctx, "client:ip").Scan(&ip); err != nil && !errors.Is(err, valkeycompat.Nil) {
		log.Fatal(err)
	}
}

func Example_migrationNativeBuilder() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress:      []string{"127.0.0.1:6379"},
		YieldBeforeFlush: true,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	native := rdb.Client()

	// Single command with the native builder:
	err = native.Do(ctx, native.B().Set().Key("user:1").Value("alice").Nx().Ex(time.Hour).Build()).Error()
	if err != nil && !valkey.IsValkeyNil(err) {
		log.Fatal(err)
	}

	// Cross-slot MGET helper safe in Cluster mode:
	m, err := valkey.MGet(native, ctx, []string{"user:1", "user:2"})
	if err == nil {
		if msg, ok := m["user:1"]; ok {
			fmt.Println(msg.ToString())
		}
	}

	// Manual pipeline with Pin() when reading command metadata after DoMulti:
	cmds := make(valkey.Commands, 0, 5)
	for i := range 5 {
		cmds = append(cmds, native.B().Get().Key("item:"+strconv.Itoa(i)).Build().Pin())
	}
	for i, resp := range native.DoMulti(ctx, cmds...) {
		v, _ := resp.ToString()
		fmt.Println(cmds[i].Commands()[1], "=", v)
	}
}
