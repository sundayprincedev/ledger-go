package jobs

type AckStatus string

const (
	AckCompleted        AckStatus = "completed"
	AckAlreadyCompleted AckStatus = "already_completed"
)

type SkippedRecipient struct {
	Index     int
	AccountID string
	Share     int64
}

type Ack struct {
	JobID   string
	Status  AckStatus
	Skipped []SkippedRecipient
}

func newAck(jobID string, status AckStatus) Ack {
	return Ack{JobID: jobID, Status: status}
}
