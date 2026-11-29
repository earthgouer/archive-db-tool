package verify

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"

	"duckdb-archive/internal/config"
	"duckdb-archive/internal/manifest"
	"duckdb-archive/internal/partition"
	"duckdb-archive/internal/source"
)

const nullSentinel = "<NULL>"
const keySeparator = "\x1f"

// sampler 是可选能力：源端按主键取回抽样行。
type sampler interface {
	SampleRows(ctx context.Context, t *config.TableConfig, w partition.Window, keyCols []string, keys [][]string) ([]source.SampleRow, error)
}

// checkSample 抽样比对：parquet 前 N 行 vs 源端同主键行。
func (c *Checker) checkSample(ctx context.Context, req VerifyRequest) ([]Diff, error) {
	keyCols := req.Table.Cursor.KeyColumns
	if len(keyCols) == 0 {
		return nil, errors.New("checksum 校验要求配置 cursor.key_columns")
	}
	limit := req.Table.Verify.ChecksumSampleRows
	if limit <= 0 {
		limit = 10000
	}
	archived, keys, err := readArchivedSample(req.ArchiveDir, req.Record.Files, keyCols, limit, req.Record.ArchivedRows)
	if err != nil {
		return nil, err
	}
	if len(archived) == 0 {
		return nil, nil
	}
	s, ok := req.Source.(sampler)
	if !ok {
		return nil, errors.New("当前数据源不支持抽样比对（checksum 档位）")
	}
	rows, err := s.SampleRows(ctx, req.Table, req.Window, keyCols, keys)
	if err != nil {
		return nil, err
	}
	srcIndex := make(map[string]map[string]string, len(rows))
	for _, r := range rows {
		m := make(map[string]string, len(r.Columns))
		for i, col := range r.Columns {
			m[col] = canonical(r.Values[i])
		}
		srcIndex[keyOf(r.Columns, r.Values, keyCols)] = m
	}

	var diffs []Diff
	for key, cols := range archived {
		srcRow, found := srcIndex[key]
		if !found {
			diffs = append(diffs, Diff{Kind: KindSampleMismatch, Column: strings.Join(keyCols, ","), Expected: "源端存在该主键", Actual: "缺失（key=" + key + "）"})
			continue
		}
		for col, want := range cols {
			got, ok := srcRow[col]
			if !ok {
				diffs = append(diffs, Diff{Kind: KindSampleMismatch, Column: col, Expected: want, Actual: "源端缺列"})
				continue
			}
			if got != want {
				diffs = append(diffs, Diff{Kind: KindSampleMismatch, Column: col, Expected: want, Actual: got})
			}
		}
	}
	return diffs, nil
}

// readArchivedSample 按主键哈希分层抽样，覆盖整个文件而不是只取前 N 行。
// 期望样本量为 limit；totalRows <= limit 时全取。
func readArchivedSample(dir string, files []manifest.FileRecord, keyCols []string, limit int, totalRows int64) (map[string]map[string]string, [][]string, error) {
	out := make(map[string]map[string]string, limit)
	var keyParts [][]string
	keepAll := totalRows > 0 && totalRows <= int64(limit)
	var threshold uint64 = ^uint64(0)
	if limit <= 0 {
		limit = 10000
		keepAll = false
	}
	if !keepAll {
		if totalRows <= 0 {
			keepAll = true
		} else {
			p := float64(limit) / float64(totalRows)
			threshold = uint64(p * 1_000_000)
			if threshold == 0 {
				threshold = 1
			}
		}
	}
	var firstKey string
	var firstVals map[string]string
	var firstParts []string
	for _, fr := range files {
		if len(out) >= limit {
			break
		}
		f, err := os.Open(filepath.Join(dir, fr.Name))
		if err != nil {
			return nil, nil, fmt.Errorf("打开 %s 失败: %w", fr.Name, err)
		}
		r := parquet.NewReader(f)
		names := make([]string, 0, 16)
		for _, c := range r.Schema().Columns() {
			names = append(names, c[0])
		}
		buf := make([]parquet.Row, 64)
		for len(out) < limit {
			n, readErr := r.ReadRows(buf)
			for i := 0; i < n && len(out) < limit; i++ {
				row := buf[i]
				vals := make(map[string]string, len(names))
				for j, name := range names {
					if j >= len(row) {
						break
					}
					v := row[j]
					if v.IsNull() {
						vals[name] = nullSentinel
						continue
					}
					vals[name] = canonical(valueAny(v))
				}
				key := keyFromMap(vals, keyCols)
				parts := make([]string, len(keyCols))
				for k, c := range keyCols {
					parts[k] = vals[c]
				}
				if firstKey == "" {
					firstKey, firstVals, firstParts = key, vals, parts
				}
				if keepAll || hashKey(key)%1_000_000 < threshold {
					if _, exists := out[key]; !exists {
						out[key] = vals
						keyParts = append(keyParts, parts)
					}
				}
			}
			if readErr != nil {
				break
			}
			if n == 0 {
				break
			}
		}
		r.Close()
		f.Close()
	}
	if len(out) == 0 && firstKey != "" {
		out[firstKey] = firstVals
		keyParts = append(keyParts, firstParts)
	}
	return out, keyParts, nil
}

func hashKey(key string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return h.Sum64()
}

func keyFromMap(vals map[string]string, keyCols []string) string {
	parts := make([]string, len(keyCols))
	for i, c := range keyCols {
		v, ok := vals[c]
		if !ok {
			v = nullSentinel
		}
		parts[i] = v
	}
	return strings.Join(parts, keySeparator)
}

func keyOf(cols []string, vals []any, keyCols []string) string {
	idx := make(map[string]int, len(cols))
	for i, c := range cols {
		idx[c] = i
	}
	parts := make([]string, len(keyCols))
	for i, c := range keyCols {
		if p, ok := idx[c]; ok {
			parts[i] = canonical(vals[p])
		} else {
			parts[i] = nullSentinel
		}
	}
	return strings.Join(parts, keySeparator)
}

func valueAny(v parquet.Value) any {
	switch v.Kind() {
	case parquet.Boolean:
		return v.Boolean()
	case parquet.Int32:
		return v.Int32()
	case parquet.Int64:
		return v.Int64()
	case parquet.Float:
		return v.Float()
	case parquet.Double:
		return v.Double()
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return string(v.ByteArray())
	default:
		return v.String()
	}
}

func canonical(v any) string {
	switch x := v.(type) {
	case nil:
		return nullSentinel
	case time.Time:
		return strconv.FormatInt(x.UnixMicro(), 10)
	case []byte:
		return string(x)
	case string:
		return x
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case bool:
		if x {
			return "true"
		}
		return "false"
	default:
		return fmt.Sprint(v)
	}
}
