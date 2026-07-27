package etcd

import (
	"context"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type ClientV3 struct {
	Client *clientv3.Client
}

func NewClientV3(client *clientv3.Client) *ClientV3 {
	return &ClientV3{Client: client}
}

func (c *ClientV3) Put(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	lease, err := c.Client.Grant(ctx, int64(ttl.Seconds()))
	if err != nil {
		return err
	}
	_, err = c.Client.Put(ctx, key, string(value), clientv3.WithLease(lease.ID))
	return err
}

func (c *ClientV3) Delete(ctx context.Context, key string) error {
	_, err := c.Client.Delete(ctx, key)
	return err
}

func (c *ClientV3) GetPrefix(ctx context.Context, prefix string) ([]KV, error) {
	resp, err := c.Client.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	items := make([]KV, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		items = append(items, KV{Key: string(kv.Key), Value: append([]byte(nil), kv.Value...)})
	}
	return items, nil
}
