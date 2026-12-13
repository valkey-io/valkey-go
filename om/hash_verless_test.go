package om

import (
	"context"
	"testing"
)

type VerlessNoEmptyField struct {
	Key string `valkey:",key"`
	Val int64
}

func TestNewHashRepositoryVerlessNoEmptyField(t *testing.T) {
	ctx := context.Background()
	client := setup(t)
	client.Do(ctx, client.B().Flushall().Build())
	defer client.Close()

	repo := NewHashRepository("hashverless", VerlessNoEmptyField{}, client)
	e := repo.NewEntity()
	e.Val = 42
	if err := repo.Save(ctx, e); err != nil {
		t.Fatal(err)
	}

	fields, err := client.Do(ctx, client.B().Hgetall().Key("hashverless:"+e.Key).Build()).AsStrMap()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := fields[""]; ok {
		t.Fatalf("unexpected empty hash field: %#v", fields)
	}
	if fields["Val"] != "42" {
		t.Fatalf("unexpected fields: %#v", fields)
	}
}
