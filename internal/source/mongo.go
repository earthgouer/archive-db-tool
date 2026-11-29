package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"duckdb-archive/internal/config"
	"duckdb-archive/internal/infra"
	"duckdb-archive/internal/partition"
	"duckdb-archive/internal/schema"
)

// Mongo 是只读 MongoDB 源实现。
type Mongo struct {
	name      string
	cfg       config.SourceConfig
	client    *mongo.Client
	db        *mongo.Database
	loc       *time.Location
	batchRows int
	maxTime   time.Duration
	logger    *slog.Logger

	mu     *sync.Mutex
	fields map[string][]schema.Field
	// bound 是导出时捕获的 _id 上界（hex），用于固定扫描快照。
	bound []string
}

// NewMongo 创建 MongoDB 源。
func NewMongo(name string, cfg config.SourceConfig, loc *time.Location, batchRows int, logger *slog.Logger) (*Mongo, error) {
	if cfg.URI == "" {
		return nil, fmt.Errorf("source %s 缺少 uri", name)
	}
	if batchRows <= 0 {
		batchRows = 5000
	}
	opts := options.Client().ApplyURI(cfg.URI)
	if rp, err := parseReadPreference(cfg.ReadPreference); err != nil {
		return nil, fmt.Errorf("source %s: %w", name, err)
	} else if rp != nil {
		opts.SetReadPreference(rp)
	}
	if rc, err := parseReadConcern(cfg.ReadConcern); err != nil {
		return nil, fmt.Errorf("source %s: %w", name, err)
	} else if rc != nil {
		opts.SetReadConcern(rc)
	}
	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, fmt.Errorf("连接 MongoDB 失败: %w", err)
	}
	maxTime := time.Duration(cfg.MaxTimeMS) * time.Millisecond
	if maxTime <= 0 {
		maxTime = 30 * time.Second
	}
	return &Mongo{
		name: name, cfg: cfg, client: client, db: client.Database(cfg.Database),
		loc: loc, batchRows: batchRows, maxTime: maxTime, logger: logger,
		mu: &sync.Mutex{}, fields: map[string][]schema.Field{},
	}, nil
}

func parseReadPreference(s string) (*readpref.ReadPref, error) {
	switch s {
	case "", "primary":
		if s == "" {
			return nil, nil
		}
		return readpref.Primary(), nil
	case "primaryPreferred":
		return readpref.PrimaryPreferred(), nil
	case "secondary":
		return readpref.Secondary(), nil
	case "secondaryPreferred":
		return readpref.SecondaryPreferred(), nil
	case "nearest":
		return readpref.Nearest(), nil
	default:
		return nil, fmt.Errorf("read_preference %q 非法", s)
	}
}

func parseReadConcern(s string) (*readconcern.ReadConcern, error) {
	switch s {
	case "":
		return nil, nil
	case "local":
		return readconcern.Local(), nil
	case "majority":
		return readconcern.Majority(), nil
	case "linearizable":
		return readconcern.Linearizable(), nil
	case "available":
		return readconcern.Available(), nil
	case "snapshot":
		return readconcern.Snapshot(), nil
	default:
		return nil, fmt.Errorf("read_concern %q 非法", s)
	}
}

// Name 返回配置中的 source key。
func (s *Mongo) Name() string { return s.name }

// Ping 探测连通性。
func (s *Mongo) Ping(ctx context.Context) error {
	return infra.Retry(ctx, 3, 500*time.Millisecond, func(ctx context.Context) error {
		return s.client.Ping(ctx, readpref.Primary())
	})
}

// Close 关闭连接。
func (s *Mongo) Close() error { return s.client.Disconnect(context.Background()) }

// Columns 返回推断出的列（首次调用后缓存，保证导出与 schema 一致）。
func (s *Mongo) Columns(ctx context.Context, t *config.TableConfig) ([]ColumnMeta, error) {
	fields, err := s.inferFields(ctx, t)
	if err != nil {
		return nil, err
	}
	out := make([]ColumnMeta, 0, len(fields))
	for _, f := range fields {
		out = append(out, ColumnMeta{
			Name:     f.Name,
			DBType:   f.DBType,
			Nullable: true,
			IsPK:     f.Name == "_id",
			Ordinal:  f.Ordinal,
		})
	}
	return out, nil
}

func (s *Mongo) inferFields(ctx context.Context, t *config.TableConfig) ([]schema.Field, error) {
	s.mu.Lock()
	if f, ok := s.fields[t.Name]; ok {
		s.mu.Unlock()
		return f, nil
	}
	s.mu.Unlock()

	limit := t.Schema.InferSampleRows
	if limit <= 0 {
		limit = 5000
	}
	docs, err := s.sampleDocs(ctx, t, limit)
	if err != nil {
		return nil, err
	}
	var fixed []string
	if t.Schema.Mode == "fixed" {
		fixed = t.Schema.Columns
	}
	fields, err := schema.InferFields(docs, schema.InferOptions{
		OnTypeConflict:    t.Schema.OnTypeConflict,
		KeepUnknownFields: config.BoolOr(t.Schema.KeepUnknownFields, true),
		FixedColumns:      fixed,
	})
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.fields[t.Name] = fields
	s.mu.Unlock()
	return fields, nil
}

func (s *Mongo) sampleDocs(ctx context.Context, t *config.TableConfig, limit int) ([]bson.Raw, error) {
	opts := options.Find().SetLimit(int64(limit)).SetBatchSize(int32(limit))
	cur, err := s.coll(t).Find(ctx, bson.D{}, opts)
	if err != nil {
		return nil, fmt.Errorf("采样集合 %s 失败: %w", t.Collection, err)
	}
	defer cur.Close(ctx)
	var docs []bson.Raw
	for cur.Next(ctx) {
		docs = append(docs, cur.Current)
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("读取采样结果失败: %w", err)
	}
	if len(docs) == 0 {
		return nil, fmt.Errorf("集合 %s 没有文档，无法推断 schema", t.Collection)
	}
	return docs, nil
}

func (s *Mongo) coll(t *config.TableConfig) *mongo.Collection {
	return s.db.Collection(t.Collection)
}

// CanDelete 通过 connectionStatus 的角色判断归档账号是否具备删除权限。
func (s *Mongo) CanDelete(ctx context.Context, t *config.TableConfig) (bool, error) {
	var res struct {
		AuthInfo struct {
			Roles []struct {
				Role string `bson:"role"`
				DB   string `bson:"db"`
			} `bson:"authenticatedUserRoles"`
		} `bson:"authInfo"`
	}
	if err := s.db.RunCommand(ctx, bson.D{{Key: "connectionStatus", Value: 1}}).Decode(&res); err != nil {
		return false, fmt.Errorf("读取 Mongo 账号角色失败: %w", err)
	}
	for _, r := range res.AuthInfo.Roles {
		switch r.Role {
		case "root", "readWriteAnyDatabase":
			return true, nil
		case "readWrite", "dbOwner", "dbAdmin":
			if r.DB == s.cfg.Database {
				return true, nil
			}
		}
	}
	if len(res.AuthInfo.Roles) == 0 {
		// 免认证部署没有角色列表，按"可删除"处理（实际权限由服务端决定）。
		return true, nil
	}
	return false, nil
}

// Count 返回窗口内文档数。
func (s *Mongo) Count(ctx context.Context, t *config.TableConfig, w partition.Window) (int64, error) {
	filter, err := s.baseFilter(t, w)
	if err != nil {
		return 0, err
	}
	n, err := s.coll(t).CountDocuments(ctx, filter)
	if err != nil {
		return 0, fmt.Errorf("统计集合 %s 窗口 %s 失败: %w", t.Collection, w.Label(), err)
	}
	return n, nil
}

// TimeBounds 返回窗口内时间列的 min/max。
func (s *Mongo) TimeBounds(ctx context.Context, t *config.TableConfig, w partition.Window) (time.Time, time.Time, error) {
	filter, err := s.baseFilter(t, w)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	col := t.Partition.TimeColumn
	pipeline := bson.A{
		bson.D{{Key: "$match", Value: filter}},
		bson.D{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: nil},
			{Key: "min", Value: bson.D{{Key: "$min", Value: "$" + col}}},
			{Key: "max", Value: bson.D{{Key: "$max", Value: "$" + col}}},
		}}},
	}
	cur, err := s.coll(t).Aggregate(ctx, pipeline)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("读取集合 %s 时间边界失败: %w", t.Collection, err)
	}
	defer cur.Close(ctx)
	var res struct {
		Min time.Time `bson:"min"`
		Max time.Time `bson:"max"`
	}
	if cur.Next(ctx) {
		if err := cur.Decode(&res); err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("解析时间边界失败: %w", err)
		}
	}
	return res.Min, res.Max, nil
}

// NullCounts 返回窗口内每列 null/缺失数。
func (s *Mongo) NullCounts(ctx context.Context, t *config.TableConfig, w partition.Window, cols []string) (map[string]int64, error) {
	if len(cols) == 0 {
		return map[string]int64{}, nil
	}
	filter, err := s.baseFilter(t, w)
	if err != nil {
		return nil, err
	}
	fields, err := s.inferFields(ctx, t)
	if err != nil {
		return nil, err
	}
	known := make([]any, 0, len(fields))
	for _, f := range fields {
		if f.Name != schema.ExtraFieldName {
			known = append(known, f.Name)
		}
	}
	// _extras 是虚拟列：文档里不存在该字段，用"存在未知字段"来判定非空。
	extraWithExpr := bson.D{{Key: "$gt", Value: bson.A{
		bson.D{{Key: "$size", Value: bson.D{{Key: "$setDifference", Value: bson.A{
			bson.D{{Key: "$map", Value: bson.D{
				{Key: "input", Value: bson.D{{Key: "$objectToArray", Value: "$$ROOT"}}},
				{Key: "in", Value: "$$this.k"},
			}}},
			known,
		}}}}},
		0,
	}}}
	group := bson.D{{Key: "_id", Value: nil}, {Key: "total", Value: bson.D{{Key: "$sum", Value: 1}}}}
	for i, c := range cols {
		var cond any
		if c == schema.ExtraFieldName {
			cond = bson.A{extraWithExpr, 1, 0}
		} else {
			cond = bson.A{
				bson.D{{Key: "$in", Value: bson.A{
					bson.D{{Key: "$type", Value: "$" + c}},
					bson.A{"missing", "null"},
				}}},
				1,
				0,
			}
		}
		group = append(group, bson.E{Key: fmt.Sprintf("c%d", i), Value: bson.D{{Key: "$sum", Value: bson.D{{Key: "$cond", Value: cond}}}}})
	}
	pipeline := bson.A{
		bson.D{{Key: "$match", Value: filter}},
		bson.D{{Key: "$group", Value: group}},
	}
	cur, err := s.coll(t).Aggregate(ctx, pipeline)
	if err != nil {
		return nil, fmt.Errorf("统计集合 %s null 数失败: %w", t.Collection, err)
	}
	defer cur.Close(ctx)
	out := make(map[string]int64, len(cols))
	if !cur.Next(ctx) {
		return out, nil
	}
	var raw bson.M
	if err := cur.Decode(&raw); err != nil {
		return nil, fmt.Errorf("解析 null 统计失败: %w", err)
	}
	total := asInt64(raw["total"])
	for i, c := range cols {
		v := asInt64(raw[fmt.Sprintf("c%d", i)])
		if c == schema.ExtraFieldName {
			// c%d 统计的是"有未知字段"的文档数。
			v = total - v
		}
		out[c] = v
	}
	return out, nil
}

// Extract 按 _id keyset 分页拉取窗口数据。
func (s *Mongo) Extract(ctx context.Context, t *config.TableConfig, w partition.Window,
	resume *infra.Checkpoint, emit func(batch Batch) error) error {
	fields, err := s.inferFields(ctx, t)
	if err != nil {
		return err
	}
	keyCol := "_id"
	if len(t.Cursor.KeyColumns) > 0 {
		keyCol = t.Cursor.KeyColumns[0]
	}
	filter, err := s.baseFilter(t, w)
	if err != nil {
		return err
	}
	if resume != nil && len(resume.LastKeyRaw) == 1 {
		last, err := parseCursorValue(resume.LastKeyRaw[0])
		if err != nil {
			return fmt.Errorf("断点游标无法解析: %w", err)
		}
		filter = append(filter, bson.E{Key: keyCol, Value: bson.D{{Key: "$gt", Value: last}}})
	}
	opts := options.Find().
		SetSort(bson.D{{Key: keyCol, Value: 1}}).
		SetBatchSize(int32(s.batchRows))
	if !config.BoolOr(t.Schema.KeepUnknownFields, true) {
		proj := bson.D{}
		seen := map[string]bool{}
		for _, f := range fields {
			proj = append(proj, bson.E{Key: f.Name, Value: 1})
			seen[f.Name] = true
		}
		for _, c := range []string{t.Partition.TimeColumn, keyCol} {
			if c != "" && !seen[c] {
				proj = append(proj, bson.E{Key: c, Value: 1})
			}
		}
		opts.SetProjection(proj)
	}
	cur, err := s.coll(t).Find(ctx, filter, opts)
	if err != nil {
		return fmt.Errorf("查询集合 %s 窗口 %s 失败: %w", t.Collection, w.Label(), err)
	}
	defer cur.Close(ctx)

	names := make([]string, len(fields))
	for i, f := range fields {
		names[i] = f.Name
	}
	batch := Batch{Columns: names}
	for cur.Next(ctx) {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, err := s.rowFromDoc(cur.Current, fields)
		if err != nil {
			return err
		}
		batch.Rows = append(batch.Rows, row)
		batch.Bytes += estimateRowBytes(row)
		if len(batch.Rows) >= s.batchRows {
			if err := emit(batch); err != nil {
				return err
			}
			batch = Batch{Columns: names}
		}
	}
	if err := cur.Err(); err != nil {
		return fmt.Errorf("读取集合 %s 失败: %w", t.Collection, err)
	}
	if len(batch.Rows) > 0 {
		if err := emit(batch); err != nil {
			return err
		}
	}
	return nil
}

func (s *Mongo) baseFilter(t *config.TableConfig, w partition.Window) (bson.D, error) {
	f := bson.D{{Key: t.Partition.TimeColumn, Value: bson.D{
		{Key: "$gte", Value: w.Start},
		{Key: "$lt", Value: w.End},
	}}}
	if t.Where != "" {
		var extra bson.D
		if err := bson.UnmarshalExtJSON([]byte(t.Where), false, &extra); err != nil {
			return nil, fmt.Errorf("where 不是合法的 JSON 过滤条件: %w", err)
		}
		f = append(f, extra...)
	}
	if len(s.bound) > 0 {
		id, err := bson.ObjectIDFromHex(s.bound[0])
		if err != nil {
			return nil, fmt.Errorf("主键上界不是 ObjectID: %w", err)
		}
		f = append(f, bson.E{Key: "_id", Value: bson.D{{Key: "$lte", Value: id}}})
	}
	return f, nil
}

// WithBound 返回固定 _id 上界的副本。
func (s *Mongo) WithBound(upper []string) Source {
	cp := *s
	cp.bound = append([]string(nil), upper...)
	return &cp
}

// MaxKey 返回窗口内最大的 _id。
func (s *Mongo) MaxKey(ctx context.Context, t *config.TableConfig, w partition.Window) ([]string, error) {
	filter, err := s.baseFilter(t, w)
	if err != nil {
		return nil, err
	}
	opts := options.FindOne().SetSort(bson.D{{Key: "_id", Value: -1}}).SetProjection(bson.D{{Key: "_id", Value: 1}})
	var doc bson.Raw
	if err := s.coll(t).FindOne(ctx, filter, opts).Decode(&doc); err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		return nil, fmt.Errorf("读取集合 %s 的 _id 上界失败: %w", t.Collection, err)
	}
	rv, err := doc.LookupErr("_id")
	if err != nil {
		return nil, nil
	}
	id, ok := rv.ObjectIDOK()
	if !ok {
		return nil, nil
	}
	return []string{id.Hex()}, nil
}

func (s *Mongo) rowFromDoc(doc bson.Raw, fields []schema.Field) ([]any, error) {
	row := make([]any, len(fields))
	known := make(map[string]bool, len(fields))
	extrasIdx := -1
	for i, f := range fields {
		if f.Name == schema.ExtraFieldName {
			extrasIdx = i
			continue
		}
		known[f.Name] = true
		rv, err := doc.LookupErr(f.Name)
		if err != nil {
			continue // 缺失 → nil
		}
		v, err := bsonValueToAny(rv)
		if err != nil {
			return nil, fmt.Errorf("字段 %s 转换失败: %w", f.Name, err)
		}
		row[i] = v
	}
	if extrasIdx >= 0 {
		elems, err := doc.Elements()
		if err != nil {
			return nil, fmt.Errorf("解析文档失败: %w", err)
		}
		extras := bson.D{}
		for _, e := range elems {
			if !known[e.Key()] && e.Key() != schema.ExtraFieldName {
				extras = append(extras, bson.E{Key: e.Key(), Value: e.Value()})
			}
		}
		if len(extras) > 0 {
			data, err := bson.MarshalExtJSON(extras, false, false)
			if err != nil {
				return nil, fmt.Errorf("序列化 _extras 失败: %w", err)
			}
			row[extrasIdx] = string(data)
		}
	}
	return row, nil
}

func bsonValueToAny(rv bson.RawValue) (any, error) {
	switch rv.Type {
	case bson.TypeObjectID:
		v, ok := rv.ObjectIDOK()
		if !ok {
			return nil, errors.New("ObjectID 解码失败")
		}
		return v.Hex(), nil
	case bson.TypeString:
		v, ok := rv.StringValueOK()
		if !ok {
			return nil, errors.New("string 解码失败")
		}
		return v, nil
	case bson.TypeSymbol, bson.TypeJavaScript:
		if v, ok := rv.SymbolOK(); ok {
			return v, nil
		}
		if v, ok := rv.JavaScriptOK(); ok {
			return v, nil
		}
		return rv.String(), nil
	case bson.TypeInt32:
		v, ok := rv.Int32OK()
		if !ok {
			return nil, errors.New("int32 解码失败")
		}
		return v, nil
	case bson.TypeInt64:
		v, ok := rv.Int64OK()
		if !ok {
			return nil, errors.New("int64 解码失败")
		}
		return v, nil
	case bson.TypeDouble:
		v, ok := rv.DoubleOK()
		if !ok {
			return nil, errors.New("double 解码失败")
		}
		return v, nil
	case bson.TypeDecimal128:
		v, ok := rv.Decimal128OK()
		if !ok {
			return nil, errors.New("decimal128 解码失败")
		}
		return v.String(), nil
	case bson.TypeBoolean:
		v, ok := rv.BooleanOK()
		if !ok {
			return nil, errors.New("boolean 解码失败")
		}
		return v, nil
	case bson.TypeDateTime:
		if t, ok := rv.TimeOK(); ok {
			return t, nil
		}
		ms, _ := rv.DateTimeOK()
		return time.UnixMilli(ms).UTC(), nil
	case bson.TypeTimestamp:
		t, i, ok := rv.TimestampOK()
		if !ok {
			return nil, errors.New("timestamp 解码失败")
		}
		return int64(t)<<32 | int64(i), nil
	case bson.TypeBinary:
		_, data, ok := rv.BinaryOK()
		if !ok {
			return nil, errors.New("binary 解码失败")
		}
		out := make([]byte, len(data))
		copy(out, data)
		return out, nil
	case bson.TypeArray, bson.TypeEmbeddedDocument, bson.TypeRegex, bson.TypeDBPointer,
		bson.TypeCodeWithScope:
		// 数组/嵌套文档按要求序列化成 JSON string。
		var v any
		if err := rv.Unmarshal(&v); err != nil {
			return nil, fmt.Errorf("嵌套值解码失败: %w", err)
		}
		return marshalJSONSafe(v)
	case bson.TypeNull, bson.TypeUndefined:
		return nil, nil
	default:
		var v any
		if err := rv.Unmarshal(&v); err != nil {
			return rv.String(), nil
		}
		return marshalJSONSafe(v)
	}
}

// marshalJSONSafe 把 BSON 原生值转成可读的 JSON 字符串。
func marshalJSONSafe(v any) (string, error) {
	data, err := json.Marshal(toJSONSafe(v))
	if err != nil {
		return "", fmt.Errorf("序列化 JSON 失败: %w", err)
	}
	return string(data), nil
}

func toJSONSafe(v any) any {
	switch x := v.(type) {
	case bson.D:
		m := make(map[string]any, len(x))
		for _, e := range x {
			m[e.Key] = toJSONSafe(e.Value)
		}
		return m
	case bson.M:
		m := make(map[string]any, len(x))
		for k, val := range x {
			m[k] = toJSONSafe(val)
		}
		return m
	case bson.A:
		out := make([]any, len(x))
		for i := range x {
			out[i] = toJSONSafe(x[i])
		}
		return out
	case bson.ObjectID:
		return x.Hex()
	case bson.Decimal128:
		return x.String()
	case bson.DateTime:
		return time.UnixMilli(int64(x)).UTC().Format(time.RFC3339Nano)
	case bson.Timestamp:
		return int64(x.T)<<32 | int64(x.I)
	case bson.Binary:
		return x.Data
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	default:
		return v
	}
}

func parseCursorValue(raw string) (any, error) {
	if id, err := bson.ObjectIDFromHex(raw); err == nil {
		return id, nil
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return n, nil
	}
	return raw, nil
}

func estimateRowBytes(row []any) int64 {
	var n int64
	for _, v := range row {
		switch x := v.(type) {
		case string:
			n += int64(len(x))
		case []byte:
			n += int64(len(x))
		case nil:
		default:
			n += 8
		}
	}
	return n
}

func asInt64(v any) int64 {
	switch x := v.(type) {
	case int32:
		return int64(x)
	case int64:
		return x
	case float64:
		return int64(x)
	default:
		return 0
	}
}

// EarliestMonth 返回集合内时间列的最早月份（YYYY-MM）。
func (s *Mongo) EarliestMonth(ctx context.Context, t *config.TableConfig) (string, error) {
	pipeline := bson.A{
		bson.D{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: nil},
			{Key: "min", Value: bson.D{{Key: "$min", Value: "$" + t.Partition.TimeColumn}}},
		}}},
	}
	cur, err := s.coll(t).Aggregate(ctx, pipeline)
	if err != nil {
		return "", fmt.Errorf("查询集合 %s 最早时间失败: %w", t.Collection, err)
	}
	defer cur.Close(ctx)
	var res struct {
		Min time.Time `bson:"min"`
	}
	if !cur.Next(ctx) {
		return "", nil
	}
	if err := cur.Decode(&res); err != nil {
		return "", fmt.Errorf("解析最早时间失败: %w", err)
	}
	if res.Min.IsZero() {
		return "", nil
	}
	return res.Min.In(s.loc).Format("2006-01"), nil
}
