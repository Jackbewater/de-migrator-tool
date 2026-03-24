package main

import (
	"fmt"
	"os"

	"copy-panel-tools/go-version/internal/cli"
)

func main() {
	cmd := cli.NewRootCmd()
	cmd.SetArgs(append([]string{"check-tree"}, os.Args[1:]...))
	if err := cmd.Execute(); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
