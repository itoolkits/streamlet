package zookeeper

import (
	"context"
	"errors"
	"strings"

	gozk "github.com/go-zookeeper/zk"
)

type GoZKClient struct {
	Conn *gozk.Conn
}

func NewGoZKClient(conn *gozk.Conn) *GoZKClient {
	return &GoZKClient{Conn: conn}
}

func (c *GoZKClient) EnsurePath(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	parts := strings.Split(strings.Trim(path, "/"), "/")
	current := ""
	for _, part := range parts {
		current += "/" + part
		exists, _, err := c.Conn.Exists(current)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		_, err = c.Conn.Create(current, nil, 0, gozk.WorldACL(gozk.PermAll))
		if errors.Is(err, gozk.ErrNodeExists) {
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *GoZKClient) CreateEphemeral(ctx context.Context, path string, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := c.Conn.Create(path, value, gozk.FlagEphemeral, gozk.WorldACL(gozk.PermAll))
	if errors.Is(err, gozk.ErrNodeExists) {
		return c.Set(ctx, path, value)
	}
	return err
}

func (c *GoZKClient) Set(ctx context.Context, path string, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, stat, err := c.Conn.Get(path)
	if err != nil {
		return err
	}
	_, err = c.Conn.Set(path, value, stat.Version)
	return err
}

func (c *GoZKClient) Delete(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, stat, err := c.Conn.Get(path)
	if errors.Is(err, gozk.ErrNoNode) {
		return nil
	}
	if err != nil {
		return err
	}
	return c.Conn.Delete(path, stat.Version)
}

func (c *GoZKClient) Children(ctx context.Context, path string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	children, _, err := c.Conn.Children(path)
	if errors.Is(err, gozk.ErrNoNode) {
		return nil, nil
	}
	return children, err
}

func (c *GoZKClient) Get(ctx context.Context, path string) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	data, _, err := c.Conn.Get(path)
	if errors.Is(err, gozk.ErrNoNode) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}
