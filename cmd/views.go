package cmd

import (
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"duckdb-archive/internal/executor"
)

// RunViews 生成 DuckDB 视图 SQL，并在 query/duckdb 存在时构建 catalog。
func RunViews(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("views", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("views 不接受多余参数 %q", fs.Arg(0))
	}
	if err := g.RejectForce("views"); err != nil {
		return ExitConfig, err
	}
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	queryDir := filepath.Join(cfg.BaseDir, "query")
	if err := os.MkdirAll(queryDir, 0o755); err != nil {
		return ExitGeneric, fmt.Errorf("创建 query 目录失败: %w", err)
	}
	var b strings.Builder
	b.WriteString("-- 由 archive views 生成；路径基于 out_dir\n")
	views := 0
	for i := range cfg.Tables {
		t := &cfg.Tables[i]
		srcCfg := cfg.Sources[t.Source]
		glob := filepath.Join(cfg.OutDir, executor.SourceDirName(srcCfg.Type, t.Source),
			srcCfg.Database, t.Name, "year=*", "month=*", "*.parquet")
		matches, _ := filepath.Glob(glob)
		if len(matches) == 0 {
			fmt.Fprintf(stdout, "跳过视图 %s：%s 下还没有归档文件\n", t.Name, filepath.Dir(glob))
			continue
		}
		fmt.Fprintf(&b, "CREATE OR REPLACE VIEW %q AS SELECT * FROM read_parquet('%s', hive_partitioning = 1, union_by_name = true);\n",
			t.Name, strings.ReplaceAll(glob, "'", "''"))
		views++
	}
	sqlPath := filepath.Join(queryDir, "views.sql")
	if err := os.WriteFile(sqlPath, []byte(b.String()), 0o644); err != nil {
		return ExitGeneric, fmt.Errorf("写入 views.sql 失败: %w", err)
	}
	fmt.Fprintf(stdout, "已生成 %s（%d 个视图）\n", sqlPath, views)
	if views == 0 {
		fmt.Fprintln(stdout, "当前没有可用的归档文件，暂不构建 catalog.duckdb")
		return ExitOK, nil
	}

	duck := filepath.Join(queryDir, "duckdb")
	if _, err := os.Stat(duck); err != nil {
		fmt.Fprintln(stdout, "提示：query/duckdb 不存在，跳过 catalog.duckdb 构建")
		return ExitOK, nil
	}
	catalog := filepath.Join(queryDir, "catalog.duckdb")
	cmd := exec.Command(duck, catalog)
	cmd.Stdin = strings.NewReader(b.String())
	cmd.Stdout = stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return ExitGeneric, fmt.Errorf("构建 catalog.duckdb 失败: %w", err)
	}
	fmt.Fprintf(stdout, "已构建 %s\n", catalog)
	return ExitOK, nil
}

// RunQuery 调用 query/duckdb 执行 SQL。
func RunQuery(args []string, stdout io.Writer) (int, error) {
	fs := flag.NewFlagSet("query", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var g Globals
	RegisterGlobals(fs, &g)
	sql := fs.String("sql", "", "要执行的 SQL")
	if err := fs.Parse(args); err != nil {
		return ExitConfig, nil
	}
	if fs.NArg() > 0 {
		return ExitConfig, fmt.Errorf("query 不接受多余参数 %q", fs.Arg(0))
	}
	if strings.TrimSpace(*sql) == "" {
		return ExitConfig, fmt.Errorf("query 需要 --sql")
	}
	cfg, err := g.LoadConfig()
	if err != nil {
		return ExitConfig, err
	}
	queryDir := filepath.Join(cfg.BaseDir, "query")
	duck := filepath.Join(queryDir, "duckdb")
	if _, err := os.Stat(duck); err != nil {
		return ExitPrecondition, fmt.Errorf("找不到 %s，请先把 duckdb 可执行文件放到 query/ 目录", duck)
	}
	catalog := filepath.Join(queryDir, "catalog.duckdb")
	cmd := exec.Command(duck, catalog, "-c", *sql)
	cmd.Stdout = stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			return exitErr.ExitCode(), nil
		}
		return ExitGeneric, fmt.Errorf("执行 duckdb 失败: %w", err)
	}
	return ExitOK, nil
}
