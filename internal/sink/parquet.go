// Package sink 把 source.Batch 流式写成 Parquet 文件。
package sink

import (
	"context"
	"fmt"
	"os"

	"github.com/parquet-go/parquet-go"

	"duckdb-archive/internal/schema"
	"duckdb-archive/internal/source"
)

// Writer 是单个 Parquet 文件的写入器。
type Writer interface {
	// Write 追加一批；内部按 row_group_max_bytes 与批大小 flush。
	Write(ctx context.Context, b source.Batch) (rows int64, err error)
	// Close 写完 footer、校验行数并原子 rename，返回 footer 中的行数。
	Close() (rows int64, err error)
	Path() string
}

// Options 是写入器参数。
type Options struct {
	MaxRowGroupBytes int64
	BatchHint        int
}

type parquetWriter struct {
	f         *os.File
	w         *parquet.Writer
	schema    *parquet.Schema
	colIdx    map[string]int
	fields    map[string]schema.Field
	path      string
	tmpPath   string
	rows      int64
	maxBytes  int64
	lastFlush int64
	batchHint int
	closed    bool
}

// New 创建一个写到 path 的写入器；数据先落到 path.tmp，Close 成功后 rename。
func New(path string, fields []schema.Field, opt Options) (Writer, error) {
	if opt.BatchHint <= 0 {
		opt.BatchHint = 5000
	}
	if opt.MaxRowGroupBytes <= 0 {
		opt.MaxRowGroupBytes = 128 << 20
	}
	ps, err := schema.BuildParquetSchema(fields)
	if err != nil {
		return nil, err
	}
	colIdx := make(map[string]int, len(fields))
	fieldByName := make(map[string]schema.Field, len(fields))
	for _, f := range fields {
		fieldByName[f.Name] = f
	}
	for i, c := range ps.Columns() {
		if len(c) != 1 {
			return nil, fmt.Errorf("暂不支持嵌套列 %v", c)
		}
		colIdx[c[0]] = i
	}
	if len(colIdx) != len(fields) {
		return nil, fmt.Errorf("schema 列数不匹配: fields=%d columns=%d", len(fields), len(colIdx))
	}

	tmpPath := path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("创建临时文件 %s 失败: %w", tmpPath, err)
	}
	w := parquet.NewWriter(f, ps,
		parquet.Compression(&parquet.Zstd),
		parquet.MaxRowsPerRowGroup(int64(opt.BatchHint)*4),
	)
	return &parquetWriter{
		f: f, w: w, schema: ps, colIdx: colIdx, fields: fieldByName,
		path: path, tmpPath: tmpPath, maxBytes: opt.MaxRowGroupBytes, batchHint: opt.BatchHint,
	}, nil
}

// Write 把一批数据写入当前 row group，必要时 flush 以控制 row group 大小。
func (p *parquetWriter) Write(ctx context.Context, b source.Batch) (int64, error) {
	if p.closed {
		return p.rows, fmt.Errorf("写入器已关闭")
	}
	row := make(parquet.Row, len(p.colIdx))
	for _, src := range b.Rows {
		if err := ctx.Err(); err != nil {
			return p.rows, err
		}
		for i, name := range b.Columns {
			ci, ok := p.colIdx[name]
			if !ok {
				continue // 源多出的列（被 exclude），跳过
			}
			v := src[i]
			if v == nil {
				row[ci] = parquet.NullValue().Level(0, 0, ci)
				continue
			}
			def := 0
			if p.fields[name].Nullable {
				def = 1
			}
			row[ci] = schema.ToValue(v, p.fields[name]).Level(0, def, ci)
		}
		if _, err := p.w.WriteRows([]parquet.Row{row}); err != nil {
			return p.rows, fmt.Errorf("写入 parquet 失败: %w", err)
		}
		p.rows++
	}
	if size := p.w.Size(); size-p.lastFlush >= p.maxBytes {
		if err := p.w.Flush(); err != nil {
			return p.rows, fmt.Errorf("flush row group 失败: %w", err)
		}
		p.lastFlush = p.w.Size()
	}
	return p.rows, nil
}

// Close 写完 footer，读回 footer 行数并与写入计数比对，最后原子 rename。
func (p *parquetWriter) Close() (int64, error) {
	if p.closed {
		return p.rows, fmt.Errorf("写入器重复关闭")
	}
	p.closed = true
	if err := p.w.Close(); err != nil {
		p.f.Close()
		os.Remove(p.tmpPath)
		return 0, fmt.Errorf("关闭 parquet writer 失败: %w", err)
	}
	if err := p.f.Sync(); err != nil {
		p.f.Close()
		os.Remove(p.tmpPath)
		return 0, fmt.Errorf("sync 临时文件失败: %w", err)
	}
	if err := p.f.Close(); err != nil {
		os.Remove(p.tmpPath)
		return 0, fmt.Errorf("关闭临时文件失败: %w", err)
	}
	footerRows, err := ReadFooterRows(p.tmpPath)
	if err != nil {
		os.Remove(p.tmpPath)
		return 0, fmt.Errorf("写入后 footer 不可读: %w", err)
	}
	if footerRows != p.rows {
		os.Remove(p.tmpPath)
		return 0, fmt.Errorf("行数不一致: 写入 %d, footer %d", p.rows, footerRows)
	}
	if err := os.Rename(p.tmpPath, p.path); err != nil {
		os.Remove(p.tmpPath)
		return 0, fmt.Errorf("提交 parquet 文件失败: %w", err)
	}
	return footerRows, nil
}

// Path 返回目标文件路径。
func (p *parquetWriter) Path() string { return p.path }

// Abort 放弃写入：关闭文件句柄并删除临时文件，目标文件保持不变。
func (p *parquetWriter) Abort() error {
	if p.closed {
		return nil
	}
	p.closed = true
	err := p.f.Close()
	os.Remove(p.tmpPath)
	if err != nil {
		return fmt.Errorf("中止写入失败: %w", err)
	}
	return nil
}

// ReadFooterRows 只读文件尾元数据，不扫数据页。
func ReadFooterRows(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		return 0, err
	}
	return pf.NumRows(), nil
}
