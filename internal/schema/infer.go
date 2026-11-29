package schema

import (
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// InferOptions 控制 BSON schema 推断。
type InferOptions struct {
	// OnTypeConflict 目前只支持 string：同一字段多种类型时降级为 string。
	OnTypeConflict string
	// KeepUnknownFields 为 true 时追加 _extras 列，收集运行期出现的未知字段。
	KeepUnknownFields bool
	// FixedColumns 非空时只保留这些列（schema.mode=fixed）。
	FixedColumns []string
}

// InferFields 从前 N 条样本文档推断字段列表（按首次出现顺序）。
func InferFields(docs []bson.Raw, opt InferOptions) ([]Field, error) {
	if opt.OnTypeConflict == "" {
		opt.OnTypeConflict = BSONString
	}
	if opt.OnTypeConflict != BSONString {
		return nil, fmt.Errorf("on_type_conflict 只支持 string，当前为 %q", opt.OnTypeConflict)
	}
	order := make([]string, 0, 16)
	kinds := make(map[string]map[string]bool, 16)
	for _, doc := range docs {
		elems, err := doc.Elements()
		if err != nil {
			return nil, fmt.Errorf("解析样本文档失败: %w", err)
		}
		for _, e := range elems {
			key := e.Key()
			if _, ok := kinds[key]; !ok {
				kinds[key] = map[string]bool{}
				order = append(order, key)
			}
			k := kindOf(e.Value())
			if k != BSONNull {
				kinds[key][k] = true
			}
		}
	}
	allow := map[string]bool{}
	for _, c := range opt.FixedColumns {
		allow[c] = true
	}
	var out []Field
	for i, name := range order {
		if len(allow) > 0 && !allow[name] {
			continue
		}
		kindSet := kinds[name]
		kind := BSONString
		switch len(kindSet) {
		case 0:
			kind = BSONString // 样本里全是 null，先按 string 存
		case 1:
			for k := range kindSet {
				kind = k
			}
		default:
			kind = opt.OnTypeConflict
		}
		f, err := FieldForBSON(name, kind, i)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("样本文档没有可用字段")
	}
	if opt.KeepUnknownFields {
		has := false
		for _, f := range out {
			if f.Name == ExtraFieldName {
				has = true
			}
		}
		if !has {
			f, err := FieldForBSON(ExtraFieldName, BSONString, len(out))
			if err != nil {
				return nil, err
			}
			out = append(out, f)
		}
	}
	return out, nil
}

// kindOf 把 BSON 值类型归一化成 Kind 名称。
func kindOf(v bson.RawValue) string {
	switch v.Type {
	case bson.TypeObjectID:
		return BSONObjectID
	case bson.TypeString, bson.TypeSymbol, bson.TypeJavaScript:
		return BSONString
	case bson.TypeInt32:
		return BSONInt32
	case bson.TypeInt64:
		return BSONInt64
	case bson.TypeDouble:
		return BSONDouble
	case bson.TypeDecimal128:
		return BSONDecimal
	case bson.TypeBoolean:
		return BSONBoolean
	case bson.TypeDateTime:
		return BSONDate
	case bson.TypeTimestamp:
		return BSONTimestamp
	case bson.TypeBinary:
		return BSONBinary
	case bson.TypeArray:
		return BSONArray
	case bson.TypeEmbeddedDocument:
		return BSONObject
	case bson.TypeNull, bson.TypeUndefined:
		return BSONNull
	default:
		return BSONOther
	}
}
