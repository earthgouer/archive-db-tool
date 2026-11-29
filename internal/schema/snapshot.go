package schema

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
)

var snapshotRe = regexp.MustCompile("^schema_v([0-9]+)[.]json$")

// Hash 对规范化 JSON（字段按名排序）求 sha256，取前 16 位十六进制。
func Hash(fields []Field) string {
	cp := append([]Field(nil), fields...)
	sort.Slice(cp, func(i, j int) bool { return cp[i].Name < cp[j].Name })
	b, err := json.Marshal(cp)
	if err != nil {
		b = []byte(fmt.Sprint(cp))
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])[:16]
}

// SaveSnapshot 在 root/<table>/ 下保存 schema_vN.json。
// 与最新一份内容一致时复用版本号，否则版本号 +1。
func SaveSnapshot(root, table string, fields []Field) (version int, hash string, err error) {
	dir := filepath.Join(root, table)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, "", fmt.Errorf("创建 schema 目录 %s 失败: %w", dir, err)
	}
	hash = Hash(fields)

	maxVer := 0
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, "", fmt.Errorf("读取 schema 目录 %s 失败: %w", dir, err)
	}
	for _, e := range entries {
		m := snapshotRe.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		v, convErr := strconv.Atoi(m[1])
		if convErr == nil && v > maxVer {
			maxVer = v
		}
	}
	if maxVer > 0 {
		prev, readErr := readSnapshot(filepath.Join(dir, fmt.Sprintf("schema_v%d.json", maxVer)))
		if readErr == nil && Hash(prev) == hash {
			return maxVer, hash, nil
		}
	}

	version = maxVer + 1
	data, err := json.MarshalIndent(fields, "", "  ")
	if err != nil {
		return 0, "", fmt.Errorf("序列化 schema 失败: %w", err)
	}
	target := filepath.Join(dir, fmt.Sprintf("schema_v%d.json", version))
	tmp := target + ".tmp"
	if err := os.WriteFile(tmp, append(data, 0x0a), 0o644); err != nil {
		return 0, "", fmt.Errorf("写入 schema 快照失败: %w", err)
	}
	if err := os.Rename(tmp, target); err != nil {
		os.Remove(tmp)
		return 0, "", fmt.Errorf("提交 schema 快照失败: %w", err)
	}
	return version, hash, nil
}

func readSnapshot(path string) ([]Field, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var fields []Field
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	return fields, nil
}
