// Package verify 实现三档归档校验：count / count_range / checksum。
package verify

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/parquet-go/parquet-go"

	"duckdb-archive/internal/clock"
	"duckdb-archive/internal/config"
	"duckdb-archive/internal/manifest"
	"duckdb-archive/internal/partition"
	"duckdb-archive/internal/source"
)

// Diff 种类，对外稳定。
const (
	KindRowsMismatch   = "ROWS_MISMATCH"
	KindBoundMismatch  = "BOUND_MISMATCH"
	KindNullMismatch   = "NULL_MISMATCH"
	KindSampleMismatch = "SAMPLE_MISMATCH"
	KindFileUnreadable = "FILE_UNREADABLE"
)

// Diff 是一处校验差异。
type Diff struct {
	Kind     string `json:"kind"`
	Column   string `json:"column,omitempty"`
	Expected string `json:"expected"`
	Actual   string `json:"actual"`
}

// ExpectedStats 是校验的期望值，由 executor 从源端采集。
type ExpectedStats struct {
	ArchivedRows int64
	SourceRows   int64
	TimeMin      time.Time
	TimeMax      time.Time
	NullCounts   map[string]int64
}

// VerifyRequest 是一次校验请求。
type VerifyRequest struct {
	Record     *manifest.Record
	Table      *config.TableConfig
	Source     source.Source
	Window     partition.Window
	Level      string
	Expected   ExpectedStats
	ArchiveDir string
}

// VerifyResult 是校验结果。
type VerifyResult struct {
	OK      bool
	Level   string
	Diffs   []Diff
	Elapsed time.Duration
}

// Checker 执行校验。
type Checker struct {
	Clock clock.Clock
	Log   *slog.Logger
}

// Stats 是单个 parquet 文件（或聚合后）的统计。
type Stats struct {
	Rows    int64
	Nulls   map[string]int64
	Min     map[string][]byte
	Max     map[string][]byte
	Columns []string
}

// FileStats 只读 footer，聚合每列 null 数与 min/max。
func FileStats(path string) (*Stats, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		return nil, err
	}
	out := &Stats{
		Rows:  pf.NumRows(),
		Nulls: map[string]int64{},
		Min:   map[string][]byte{},
		Max:   map[string][]byte{},
	}
	seen := map[string]bool{}
	for _, c := range pf.Schema().Columns() {
		if len(c) == 1 && !seen[c[0]] {
			seen[c[0]] = true
			out.Columns = append(out.Columns, c[0])
		}
	}
	for _, rg := range pf.Metadata().RowGroups {
		for _, cc := range rg.Columns {
			if len(cc.MetaData.PathInSchema) != 1 {
				continue
			}
			name := cc.MetaData.PathInSchema[0]
			s := cc.MetaData.Statistics
			out.Nulls[name] += s.NullCount
			if s.MinValue != nil && (out.Min[name] == nil || string(s.MinValue) < string(out.Min[name])) {
				out.Min[name] = s.MinValue
			}
			if s.MaxValue != nil && (out.Max[name] == nil || string(s.MaxValue) > string(out.Max[name])) {
				out.Max[name] = s.MaxValue
			}
		}
	}
	return out, nil
}

// Check 按档位执行校验。
func (c *Checker) Check(ctx context.Context, req VerifyRequest) (*VerifyResult, error) {
	if req.Record == nil {
		return nil, fmt.Errorf("校验请求缺少归档记录")
	}
	if c.Clock == nil {
		c.Clock = clock.Real{}
	}
	start := c.Clock.Now()
	res := &VerifyResult{Level: req.Level}

	stats, diffs := collectStats(req)
	res.Diffs = append(res.Diffs, diffs...)

	switch req.Level {
	case "count":
		// 只做 footer 检查
	case "count_range":
		res.Diffs = append(res.Diffs, c.checkRange(ctx, req, stats)...)
	case "checksum":
		res.Diffs = append(res.Diffs, c.checkRange(ctx, req, stats)...)
		sampleDiffs, err := c.checkSample(ctx, req)
		if err != nil {
			return nil, err
		}
		res.Diffs = append(res.Diffs, sampleDiffs...)
	default:
		return nil, fmt.Errorf("未知校验档位 %q（可选 count|count_range|checksum）", req.Level)
	}
	res.OK = len(res.Diffs) == 0
	res.Elapsed = c.Clock.Now().Sub(start)
	return res, nil
}

// collectStats 读取每个文件的 footer，并检查文件可读性与行数。
func collectStats(req VerifyRequest) (*Stats, []Diff) {
	agg := &Stats{Nulls: map[string]int64{}, Min: map[string][]byte{}, Max: map[string][]byte{}}
	var diffs []Diff
	seen := map[string]bool{}
	for _, fr := range req.Record.Files {
		path := filepath.Join(req.ArchiveDir, fr.Name)
		st, err := FileStats(path)
		if err != nil {
			diffs = append(diffs, Diff{Kind: KindFileUnreadable, Column: fr.Name, Expected: "readable", Actual: err.Error()})
			continue
		}
		agg.Rows += st.Rows
		for _, col := range st.Columns {
			if !seen[col] {
				seen[col] = true
				agg.Columns = append(agg.Columns, col)
			}
		}
		for col, n := range st.Nulls {
			agg.Nulls[col] += n
		}
		for col, b := range st.Min {
			if agg.Min[col] == nil || string(b) < string(agg.Min[col]) {
				agg.Min[col] = b
			}
		}
		for col, b := range st.Max {
			if agg.Max[col] == nil || string(b) > string(agg.Max[col]) {
				agg.Max[col] = b
			}
		}
		if st.Rows != fr.Rows {
			diffs = append(diffs, Diff{
				Kind: KindRowsMismatch, Column: fr.Name,
				Expected: fmt.Sprint(fr.Rows), Actual: fmt.Sprint(st.Rows),
			})
		}
	}
	if agg.Rows != req.Record.ArchivedRows {
		diffs = append(diffs, Diff{
			Kind:     KindRowsMismatch,
			Expected: fmt.Sprint(req.Record.ArchivedRows), Actual: fmt.Sprint(agg.Rows),
		})
	}
	return agg, diffs
}

func (c *Checker) checkRange(ctx context.Context, req VerifyRequest, stats *Stats) []Diff {
	var diffs []Diff
	if req.Expected.SourceRows != req.Record.ArchivedRows {
		diffs = append(diffs, Diff{
			Kind:     KindRowsMismatch,
			Expected: fmt.Sprint(req.Record.ArchivedRows), Actual: fmt.Sprint(req.Expected.SourceRows),
		})
	}
	// 时间边界：唯一可靠的硬判据（int64 统计不会被截断）。
	col := req.Table.Partition.TimeColumn
	minB, maxB := stats.Min[col], stats.Max[col]
	if minB != nil || maxB != nil {
		if len(minB) < 8 || len(maxB) < 8 {
			diffs = append(diffs, Diff{Kind: KindBoundMismatch, Column: col, Expected: "8 字节 int64 统计", Actual: fmt.Sprintf("%d/%d 字节", len(minB), len(maxB))})
		} else {
			minV := int64(binary.LittleEndian.Uint64(minB))
			maxV := int64(binary.LittleEndian.Uint64(maxB))
			if minV < req.Window.StartMicros() || maxV >= req.Window.EndMicros() {
				diffs = append(diffs, Diff{
					Kind: KindBoundMismatch, Column: col,
					Expected: fmt.Sprintf("[%d, %d)", req.Window.StartMicros(), req.Window.EndMicros()),
					Actual:   fmt.Sprintf("[%d, %d]", minV, maxV),
				})
			}
		}
	} else if stats.Rows > 0 {
		diffs = append(diffs, Diff{Kind: KindBoundMismatch, Column: col, Expected: "footer min/max", Actual: "缺失"})
	}
	for name, want := range req.Expected.NullCounts {
		got, ok := stats.Nulls[name]
		if !ok {
			diffs = append(diffs, Diff{Kind: KindNullMismatch, Column: name, Expected: fmt.Sprint(want), Actual: "列缺失"})
			continue
		}
		if got != want {
			diffs = append(diffs, Diff{Kind: KindNullMismatch, Column: name, Expected: fmt.Sprint(want), Actual: fmt.Sprint(got)})
		}
	}
	// string 列 min/max 可能被截断，只提示不作为失败判据。
	if c.Log != nil && stats.Rows > 0 {
		c.Log.Debug("string 列边界仅作参考，不参与硬判定",
			"table", req.Table.Name, "month", req.Record.Month)
	}
	return diffs
}
