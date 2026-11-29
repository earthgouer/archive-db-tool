package source

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"duckdb-archive/internal/config"
	"duckdb-archive/internal/partition"
)

// MongoPurger 使用 _id 分批删除。
type MongoPurger struct {
	name   string
	cfg    config.SourceConfig
	client *mongo.Client
	db     *mongo.Database
	loc    *time.Location
	logger *slog.Logger
}

// NewMongoPurger 创建清理连接（沿用 source 的 uri）。
func NewMongoPurger(name string, cfg config.SourceConfig, loc *time.Location, logger *slog.Logger) (*MongoPurger, error) {
	if cfg.Purge == nil || !cfg.Purge.Enabled {
		return nil, fmt.Errorf("source %s 未启用 purge 账号（sources.%s.purge.enabled）", name, name)
	}
	uri, err := purgeURI(cfg)
	if err != nil {
		return nil, err
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, fmt.Errorf("连接 MongoDB 失败: %w", err)
	}
	return &MongoPurger{name: name, cfg: cfg, client: client, db: client.Database(cfg.Database), loc: loc, logger: logger}, nil
}

// purgeURI 用 purge 账号覆盖 uri 中的认证信息（以及可选的 host/port）；
// user 留空表示复用 uri 里已有的归档账号（单账号部署）。
func purgeURI(cfg config.SourceConfig) (string, error) {
	u, err := url.Parse(cfg.URI)
	if err != nil {
		return "", fmt.Errorf("解析 mongo uri 失败: %w", err)
	}
	if cfg.Purge.User != "" {
		u.User = url.UserPassword(cfg.Purge.User, cfg.Purge.Password)
	}
	if cfg.Purge.Host != "" {
		port := cfg.Purge.Port
		if port == 0 {
			port = 27017
		}
		u.Host = net.JoinHostPort(cfg.Purge.Host, strconv.Itoa(port))
	}
	return u.String(), nil
}

// Ping 探测连通性。
func (p *MongoPurger) Ping(ctx context.Context) error { return p.client.Ping(ctx, readpref.Primary()) }

// Close 关闭连接。
func (p *MongoPurger) Close() error { return p.client.Disconnect(context.Background()) }

// DeletePlan 返回本批待删 _id。
func (p *MongoPurger) DeletePlan(ctx context.Context, t *config.TableConfig, w partition.Window,
	where string, afterKey string, limit int) ([]string, error) {
	filter := bson.D{{Key: t.Partition.TimeColumn, Value: bson.D{
		{Key: "$gte", Value: w.Start}, {Key: "$lt", Value: w.End},
	}}}
	if where != "" {
		var extra bson.D
		if err := bson.UnmarshalExtJSON([]byte(where), false, &extra); err != nil {
			return nil, fmt.Errorf("where 不是合法 JSON: %w", err)
		}
		filter = append(filter, extra...)
	}
	if afterKey != "" {
		id, err := bson.ObjectIDFromHex(afterKey)
		if err != nil {
			return nil, fmt.Errorf("游标不是 ObjectID: %w", err)
		}
		filter = append(filter, bson.E{Key: "_id", Value: bson.D{{Key: "$gt", Value: id}}})
	}
	opts := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(limit))
	opts.SetProjection(bson.D{{Key: "_id", Value: 1}})
	cur, err := p.db.Collection(t.Collection).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var keys []string
	for cur.Next(ctx) {
		rv, err := cur.Current.LookupErr("_id")
		if err != nil {
			continue
		}
		id, ok := rv.ObjectIDOK()
		if !ok {
			return nil, fmt.Errorf("_id 不是 ObjectID，purge 暂不支持")
		}
		keys = append(keys, id.Hex())
	}
	return keys, cur.Err()
}

// DeleteBatch 删除一批 _id。
func (p *MongoPurger) DeleteBatch(ctx context.Context, t *config.TableConfig, keys []string) (int64, error) {
	ids := make([]any, 0, len(keys))
	for _, k := range keys {
		id, err := bson.ObjectIDFromHex(k)
		if err != nil {
			return 0, err
		}
		ids = append(ids, id)
	}
	res, err := p.db.Collection(t.Collection).DeleteMany(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}})
	if err != nil {
		return 0, err
	}
	return res.DeletedCount, nil
}

// RecoveredKey 暂不支持中途恢复。
func (p *MongoPurger) RecoveredKey(ctx context.Context, t *config.TableConfig, w partition.Window) (string, error) {
	return "", nil
}

// ReplicaLag Mongo 无复制延迟概念，返回 0。
func (p *MongoPurger) ReplicaLag(ctx context.Context) (time.Duration, error) { return 0, nil }
