package cmd

import (
	"encoding/json"
	"fmt"
	"io"
	"runtime"
)

// BuildInfo 是构建期注入的版本信息。
type BuildInfo struct {
	Version string
	Commit  string
	Built   string
}

// RunVersion 打印版本信息。
func RunVersion(g Globals, info BuildInfo, out io.Writer) (int, error) {
	platform := runtime.GOOS + "/" + runtime.GOARCH
	if g.JSON {
		payload := struct {
			Version   string `json:"version"`
			Commit    string `json:"commit"`
			Built     string `json:"built"`
			GoVersion string `json:"go_version"`
			Platform  string `json:"platform"`
		}{
			Version:   info.Version,
			Commit:    info.Commit,
			Built:     info.Built,
			GoVersion: runtime.Version(),
			Platform:  platform,
		}
		enc := json.NewEncoder(out)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(payload); err != nil {
			return ExitGeneric, err
		}
		return ExitOK, nil
	}
	fmt.Fprintf(out, "archive %s\n", info.Version)
	fmt.Fprintf(out, "commit:   %s\n", info.Commit)
	fmt.Fprintf(out, "built:    %s\n", info.Built)
	fmt.Fprintf(out, "go:       %s\n", runtime.Version())
	fmt.Fprintf(out, "platform: %s\n", platform)
	return ExitOK, nil
}
