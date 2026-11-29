// Command archive 是 DuckDB/Parquet 数据归档工具的唯一入口。
// 这里只做 flag 解析与子命令分发，业务逻辑全部放在 internal/ 下。
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"duckdb-archive/cmd"
)

var (
	version = "dev"
	commit  = "unknown"
	built   = "unknown"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		usage(os.Stderr)
		return cmd.ExitConfig
	}
	switch args[0] {
	case "version":
		fs, g := newFlagSet("version")
		if code := parse(fs, args[1:]); code != cmd.ExitOK {
			return code
		}
		return finish(cmd.RunVersion(*g, buildInfo(), os.Stdout))
	case "doctor":
		fs, g := newFlagSet("doctor")
		if code := parse(fs, args[1:]); code != cmd.ExitOK {
			return code
		}
		return finish(cmd.RunDoctor(*g, buildInfo(), os.Stdout))
	case "plan":
		return finish(cmd.RunPlan(args[1:], os.Stdout))
	case "export":
		return finish(cmd.RunExport(args[1:], os.Stdout))
	case "manifest":
		return finish(cmd.RunManifest(args[1:], os.Stdout))
	case "verify":
		return finish(cmd.RunVerify(args[1:], os.Stdout))
	case "serve":
		return finish(cmd.RunServe(args[1:], os.Stdout))
	case "status":
		return finish(cmd.RunStatus(args[1:], os.Stdout))
	case "stop":
		return finish(cmd.RunStop(args[1:], os.Stdout))
	case "purge":
		return finish(cmd.RunPurge(args[1:], os.Stdout))
	case "compact":
		return finish(cmd.RunCompact(args[1:], os.Stdout))
	case "views":
		return finish(cmd.RunViews(args[1:], os.Stdout))
	case "query":
		return finish(cmd.RunQuery(args[1:], os.Stdout))
	case "help", "-h", "--help":
		usage(os.Stdout)
		return cmd.ExitOK
	default:
		fmt.Fprintf(os.Stderr, "未知子命令 %q\n\n", args[0])
		usage(os.Stderr)
		return cmd.ExitConfig
	}
}

func newFlagSet(name string) (*flag.FlagSet, *cmd.Globals) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	g := &cmd.Globals{}
	cmd.RegisterGlobals(fs, g)
	return fs, g
}

// parse 解析参数，-h 视为成功。
func parse(fs *flag.FlagSet, args []string) int {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return cmd.ExitOK
		}
		return cmd.ExitConfig
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "%s 不接受多余参数 %q\n", fs.Name(), fs.Arg(0))
		return cmd.ExitConfig
	}
	return cmd.ExitOK
}

func finish(code int, err error) int {
	if err == nil {
		return code
	}
	fmt.Fprintf(os.Stderr, "错误: %v\n", err)
	if code == cmd.ExitOK {
		return cmd.ExitGeneric
	}
	return code
}

func buildInfo() cmd.BuildInfo {
	return cmd.BuildInfo{Version: version, Commit: commit, Built: built}
}

const usageText = `archive — DuckDB/Parquet 数据归档工具

用法:
  archive <子命令> [flags]

已实现:
  version      打印版本信息
  doctor       检查配置、目录、数据库连通性与索引
  plan         只查信息：预估行数/字节/索引判定
  export       导出到 Parquet 并写 manifest
  verify       三档校验（count / count_range / checksum）
  manifest     查询归档记录（--list）
  serve        常驻调度器（--daemon / --once / --dry-run）
  status       查看调度器与最近任务
  stop         停止常驻进程
  purge        四道闸门 + 分批删除（不可回滚）
  compact      合并同月小文件（行数守恒）
  views        生成 query/views.sql
  query        调用 query/duckdb 执行 SQL

全局 flag:
  --config <path>   配置文件路径（默认 ./config.yaml 或二进制所在目录）
  --log-level <lvl> debug|info|warn|error
  --json            以 JSON 输出汇总
  --dry-run         只打印将要执行的动作
  --force           仅 purge 可用
`

func usage(w *os.File) {
	fmt.Fprint(w, usageText)
}
