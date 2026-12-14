package constants

import "time"

const (
	DefaultSeedPath    = "internal/data/seed.json"
	DefaultJournalPath = "internal/data/ledger.log"
	DefaultELedgerPath = "internal/data/errors.jsonl"

	ShutdownGracePeriod = 4 * time.Second
)

const (
	DefaultServeDataDir = "serve-data"

	ServeStepPace      = 120 * time.Millisecond
	ServeSlowDiskDelay = 2600 * time.Millisecond
	ServeRestartDelay  = 1500 * time.Millisecond
	ServeJobTimeout    = 30 * time.Second
)
