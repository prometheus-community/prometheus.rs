// check-lock-interop exercises the pinned Prometheus file lock from another process.
// Build from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
// Usage: go run /path/to/prometheus.rs/crates/tsdb/tools/check-lock-interop.go hold|probe DATA_DIRECTORY.
// Hold prints LOCKED and waits for one stdin line or EOF; probe releases immediately.
// Lock failures exit 2. Release leaves the lock file, as fileutil.Flock specifies.
package main

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

func main() {
	if len(os.Args) != 3 || (os.Args[1] != "hold" && os.Args[1] != "probe") {
		fmt.Fprintln(os.Stderr, "usage: check-lock-interop hold|probe DATA_DIRECTORY")
		os.Exit(1)
	}
	commit, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil || strings.TrimSpace(string(commit)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		fmt.Fprintln(os.Stderr, "run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f")
		os.Exit(1)
	}
	lock, _, err := fileutil.Flock(filepath.Join(os.Args[2], "lock"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	fmt.Println("LOCKED")
	if os.Args[1] == "hold" {
		_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	}
	if err := lock.Release(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
