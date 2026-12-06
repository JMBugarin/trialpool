//go:build linux

// Command launcher runs TPL/1 operations inside a Trialpool sandbox.
//
//	launcher serve                      one operation over stdin/stdout (TPL/1)
//	launcher boot -- [program args...]  container init: nonce, program, reaping
//	launcher sandboxd-token --seed F --out F  publish the Pod's sandboxd token digest
//	launcher install /dest              copy this binary into the launcher mount
//	launcher install-scorer rel/path    write a trusted scorer fixture (root)
//	launcher version
package main

import (
	"fmt"
	"os"
	"runtime"

	"github.com/JMBugarin/trialpool/launcher/internal/boot"
	"github.com/JMBugarin/trialpool/launcher/internal/install"
	"github.com/JMBugarin/trialpool/launcher/internal/sandboxd"
	"github.com/JMBugarin/trialpool/launcher/internal/serve"
	"github.com/JMBugarin/trialpool/launcher/internal/stage1"
	"github.com/JMBugarin/trialpool/launcher/internal/stagewire"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func init() {
	// Stage 1 checks credentials, sets no_new_privs and calls execve on the
	// main thread; keep the main goroutine there.
	runtime.LockOSThread()
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: launcher serve | boot -- program... | install DEST | install-scorer PATH | sandboxd-token --seed F --out F | version")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "serve":
		os.Exit(serve.Main())
	case stagewire.Subcommand:
		os.Exit(stage1.Main())
	case "boot":
		os.Exit(boot.Main(os.Args[2:]))
	case "install":
		os.Exit(install.Launcher(os.Args[2:]))
	case "sandboxd-token":
		os.Exit(sandboxd.Main(os.Args[2:]))
	case "install-scorer":
		os.Exit(install.Scorer(os.Args[2:]))
	case "version":
		fmt.Println(version)
	default:
		fmt.Fprintf(os.Stderr, "launcher: unknown subcommand %q\n", os.Args[1])
		os.Exit(2)
	}
}
