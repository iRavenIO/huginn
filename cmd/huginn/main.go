// Command huginn is the one program of Huginn. The first argument chooses what it does.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"syscall"
	// The meter's windows need the time zones, and the image may hold none.
	_ "time/tzdata"

	"github.com/iRavenIO/huginn/internal/app"
	"github.com/iRavenIO/odin/pkg/version"
)

func main() {
	var command string
	if len(os.Args) == 2 {
		command = os.Args[1]
	}
	switch {
	case command == "version":
		fmt.Println(version.Release)
		return
	case command == app.Migrate || slices.Contains(app.Services, command):
	default:
		fmt.Fprintln(os.Stderr, "usage: huginn gateway|catalog|meter|jobs|migrate|version")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	err := app.Run(ctx, command)
	stop()
	switch {
	case err == nil:
	case errors.Is(err, app.ErrRefused):
		fmt.Fprintln(os.Stderr, "huginn:", err)
		os.Exit(version.ExitRefused)
	default:
		fmt.Fprintln(os.Stderr, "huginn:", err)
		os.Exit(1)
	}
}
