package eledger

const (
	ShutdownCompleted     = "completed"
	ShutdownSignal        = "signal"
	ShutdownGraceExpired  = "grace expired"
	ShutdownStartupFailed = "startup failed"
)

type Sink interface {
	Write(entry EledgerEntry) error
	RecordStartup() error
	Shutdown(reason string) error
	Close() error
}

var _ Sink = (*ELedgerWriter)(nil)
