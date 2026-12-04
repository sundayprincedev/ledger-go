package constants

import "time"

const (
	DefaultSeedPath    = "internal/data/seed.json"
	DefaultJournalPath = "internal/data/ledger.log"
	DefaultELedgerPath = "internal/data/errors.jsonl"

	ShutdownGracePeriod = 4 * time.Second
)
