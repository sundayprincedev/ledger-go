package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/sundayprincedev/ledger/internal/constants"
)

func main() {
	os.Exit(realMain())
}

func realMain() int {
	cfg := config{grace: constants.ShutdownGracePeriod}
	flag.StringVar(&cfg.seedPath, "seed", constants.DefaultSeedPath, "path to the seed file")
	flag.StringVar(&cfg.journalPath, "journal", constants.DefaultJournalPath, "path to the journal file")
	flag.StringVar(&cfg.eledgerPath, "eledger", constants.DefaultELedgerPath, "path to the error ledger file")
	flag.BoolVar(&cfg.trace, "trace", false, "print every pipeline step of every job")

	serve := serveConfig{
		slowDisk:     constants.ServeSlowDiskDelay,
		restartDelay: constants.ServeRestartDelay,
		grace:        constants.ShutdownGracePeriod,
		jobTimeout:   constants.ServeJobTimeout,
	}
	serveMode := flag.Bool("serve", false, "run as a long-lived HTTP server for the web UI")
	flag.StringVar(&serve.addr, "addr", ":8080", "address the server listens on; PORT overrides it")
	flag.StringVar(&serve.dataDir, "data", constants.DefaultServeDataDir, "directory holding the server's seed, journal and error ledger")
	flag.StringVar(&serve.uiDir, "ui", "", "directory of the built web UI to serve")
	flag.DurationVar(&serve.pace, "pace", constants.ServeStepPace, "pause after each pipeline step in serve mode, so a job can be watched")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		stop()
	}()

	if *serveMode {
		serve.seedSource = cfg.seedPath
		if port := os.Getenv("PORT"); port != "" {
			serve.addr = ":" + port
		}
		return serveMain(ctx, serve)
	}

	if _, err := run(ctx, cfg, os.Stdout); err != nil {
		log.Println(err)
		return 1
	}
	return 0
}
