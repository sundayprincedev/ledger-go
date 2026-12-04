package jobs

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/sundayprincedev/ledger/internal/accounts"
	"github.com/sundayprincedev/ledger/internal/constants"
	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/ledger"
)

func testStore(t *testing.T) *ledger.AccountStore {
	t.Helper()

	store := ledger.NewAccountStore()
	current := func(id string, tier constants.KYCTier) *accounts.CurrentAccount {
		return &accounts.CurrentAccount{
			Account:  accounts.Account{BaseAccount: accounts.BaseAccount{AccountID: id, CurrencyCode: "NGN"}},
			Customer: accounts.Customer{Tier: tier},
		}
	}

	adds := []error{
		store.AddCurrent(current("CUR-001", constants.TierTwo)),
		store.AddCurrent(current("CUR-003", constants.TierThree)),
		store.AddCurrent(current("CUR-004", constants.TierOne)),
		store.AddCurrent(current("CUR-009", 0)),
		store.AddCurrent(&accounts.CurrentAccount{
			Account:  accounts.Account{BaseAccount: accounts.BaseAccount{AccountID: "CUR-005", CurrencyCode: "USD"}},
			Customer: accounts.Customer{Tier: constants.TierTwo},
		}),
		store.AddHouse(&accounts.House{Account: accounts.Account{BaseAccount: accounts.BaseAccount{AccountID: "HOUSE-NGN", CurrencyCode: "NGN"}}}),
		store.AddSuspense(&accounts.Suspense{Account: accounts.Account{BaseAccount: accounts.BaseAccount{AccountID: "SUSPENSE-NGN", CurrencyCode: "NGN"}}}),
	}
	for _, err := range adds {
		if err != nil {
			t.Fatalf("seeding test store: %v", err)
		}
	}
	return store
}

func fxTestStore(t *testing.T) *ledger.AccountStore {
	t.Helper()

	store := testStore(t)
	for _, currency := range []string{"NGN", "USD"} {
		err := store.AddFXPosition(&accounts.FXPosition{Account: accounts.Account{BaseAccount: accounts.BaseAccount{AccountID: "FX-" + currency, CurrencyCode: currency}}})
		if err != nil {
			t.Fatalf("seeding fx account: %v", err)
		}
	}
	return store
}

func TestKYCChecker(t *testing.T) {
	tests := []struct {
		name    string
		intent  func() Intent
		wantErr error
	}{
		{"within limits", testIntent, nil},
		{"amount exactly at the sender limit", func() Intent {
			i := testIntent()
			i.FromAccountID, i.ToAccountID, i.Amount = "CUR-004", "CUR-001", 50000
			return i
		}, nil},
		{"sender over transfer limit", func() Intent {
			i := testIntent()
			i.FromAccountID, i.ToAccountID, i.Amount = "CUR-004", "CUR-001", 60000
			return i
		}, apperrors.ErrTransferLimitExceeded},
		{"receiver over receive limit", func() Intent {
			i := testIntent()
			i.FromAccountID, i.ToAccountID, i.Amount = "CUR-003", "CUR-004", 250000
			return i
		}, apperrors.ErrReceiveLimitExceeded},
		{"unknown sender", func() Intent {
			i := testIntent()
			i.FromAccountID = "NOPE"
			return i
		}, apperrors.ErrAccountNotFound},
		{"unknown receiver", func() Intent {
			i := testIntent()
			i.ToAccountID = "NOPE"
			return i
		}, apperrors.ErrAccountNotFound},
		{"sender without a tier", func() Intent {
			i := testIntent()
			i.FromAccountID = "CUR-009"
			return i
		}, apperrors.ErrTierLimitsNotFound},
		{"house sender is skipped", func() Intent {
			i := testIntent()
			i.Type, i.FromAccountID, i.ToAccountID = OpHouseTransfer, "HOUSE-NGN", "CUR-004"
			return i
		}, nil},
		{"house receiver is skipped", func() Intent {
			i := testIntent()
			i.Type, i.ToAccountID = OpHouseTransfer, "HOUSE-NGN"
			return i
		}, nil},
		{"bulk within limits", func() Intent {
			i := validBulkIntent()
			i.Amount = 60000
			return i
		}, nil},
		{"bulk sender over transfer limit", func() Intent {
			i := validBulkIntent()
			i.FromAccountID, i.Amount = "CUR-004", 60000
			return i
		}, apperrors.ErrTransferLimitExceeded},
	}

	store := testStore(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := kycChecker(store, tc.intent())
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("expected no error, got: %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v, got: %v", tc.wantErr, err)
			}
		})
	}
}

func TestKYCLimitErrorCarriesAccountAmountAndLimit(t *testing.T) {
	intent := testIntent()
	intent.FromAccountID, intent.ToAccountID, intent.Amount = "CUR-004", "CUR-001", 60000

	err := kycChecker(testStore(t), intent)

	var limitErr *apperrors.LimitError
	if !errors.As(err, &limitErr) {
		t.Fatalf("expected a LimitError, got: %v", err)
	}
	if limitErr.AccountID != "CUR-004" || limitErr.Amount != 60000 || limitErr.Limit != 50000 {
		t.Fatalf("unexpected LimitError contents: %+v", limitErr)
	}
}

func TestKYCFailureFailsJobAndReleasesClaim(t *testing.T) {
	registry := ledger.NewIDRegistry()
	wr := NewWriteWorker(context.Background())

	jobCh := make(chan *Job, 1)
	errCh := make(chan Failure, 2)
	resultsCh := make(chan JobResult, 1)

	wr.Start(1, jobCh, errCh, resultsCh, wr.WriteWork(registry, testStore(t), ledger.NewBalances(), testWriter(t)))

	over := testIntent()
	over.FromAccountID, over.ToAccountID = "CUR-004", "CUR-001"
	job := NewWriteJob(over, 0)

	jobCh <- job
	close(jobCh)
	wr.Wg.Wait()

	result := <-resultsCh
	if result.Success || !errors.Is(result.Err, apperrors.ErrTransferLimitExceeded) {
		t.Fatalf("expected ErrTransferLimitExceeded, got: %+v", result)
	}

	var pipelineErr *apperrors.JobPipelineError
	if !errors.As(result.Err, &pipelineErr) || pipelineErr.Step != apperrors.PipelineStepKYC {
		t.Fatalf("expected a kyc-step pipeline error, got: %v", result.Err)
	}

	if _, err := registry.LoadJob(job.ID); !errors.Is(err, apperrors.ErrJobNotFound) {
		t.Fatalf("a job rejected after registering must release its claim, got: %v", err)
	}
}

func TestKYCCheckRecipientsSkipsOnlyThoseOverTheirReceiveLimit(t *testing.T) {
	recipients := []Recipient{{AccountID: "CUR-001"}, {AccountID: "CUR-004"}, {AccountID: "CUR-003"}}
	shares := []int64{100000, 300000, 100000}

	passed, rejected, err := kycCheckRecipients(testStore(t), recipients, shares)
	if err != nil {
		t.Fatalf("kycCheckRecipients: %v", err)
	}

	if !reflect.DeepEqual(passed, []int{0, 2}) {
		t.Fatalf("want recipients 0 and 2 to pass, got %v", passed)
	}
	if len(rejected) != 1 || rejected[0].Index != 1 || rejected[0].AccountID != "CUR-004" || rejected[0].Share != 300000 {
		t.Fatalf("want recipient 1 (CUR-004) rejected with its share, got %+v", rejected)
	}
	var limitErr *apperrors.LimitError
	if !errors.As(rejected[0].Err, &limitErr) || limitErr.Limit != 200000 || !errors.Is(rejected[0].Err, apperrors.ErrReceiveLimitExceeded) {
		t.Fatalf("the rejection must carry the receive limit, got %v", rejected[0].Err)
	}
}

func TestKYCCheckRecipientsAllowsAShareExactlyAtTheLimit(t *testing.T) {
	passed, rejected, err := kycCheckRecipients(testStore(t), []Recipient{{AccountID: "CUR-004"}}, []int64{200000})

	if err != nil || len(rejected) != 0 || !reflect.DeepEqual(passed, []int{0}) {
		t.Fatalf("a share equal to the limit must pass: passed %v, rejected %+v, err %v", passed, rejected, err)
	}
}

func TestKYCCheckRecipientsLetsEveryoneThroughWhenAllAreWithinLimits(t *testing.T) {
	recipients := []Recipient{{AccountID: "CUR-001"}, {AccountID: "CUR-003"}}

	passed, rejected, err := kycCheckRecipients(testStore(t), recipients, []int64{1000, 2000})

	if err != nil || len(rejected) != 0 || !reflect.DeepEqual(passed, []int{0, 1}) {
		t.Fatalf("passed %v, rejected %+v, err %v", passed, rejected, err)
	}
}

func TestKYCCheckRecipientsReportsEveryViolatorNotJustTheFirst(t *testing.T) {
	recipients := []Recipient{{AccountID: "CUR-004"}, {AccountID: "CUR-001"}, {AccountID: "CUR-004"}}

	passed, rejected, err := kycCheckRecipients(testStore(t), recipients, []int64{300000, 100, 250000})
	if err != nil {
		t.Fatalf("kycCheckRecipients: %v", err)
	}

	if !reflect.DeepEqual(passed, []int{1}) || len(rejected) != 2 || rejected[0].Index != 0 || rejected[1].Index != 2 {
		t.Fatalf("passed %v, rejected %+v", passed, rejected)
	}
}

func TestKYCCheckRecipientsFailsTheJobForProblemsThatAreNotLimits(t *testing.T) {
	tests := []struct {
		name      string
		recipient string
		wantErr   error
	}{
		{"unknown account", "NOPE-1", apperrors.ErrAccountNotFound},
		{"tier with no limits", "CUR-009", apperrors.ErrTierLimitsNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			recipients := []Recipient{{AccountID: "CUR-001"}, {AccountID: tc.recipient}}

			_, _, err := kycCheckRecipients(testStore(t), recipients, []int64{100, 100})

			var recipientErr *apperrors.RecipientKYCError
			if !errors.As(err, &recipientErr) || recipientErr.Index != 1 || recipientErr.AccountID != tc.recipient {
				t.Fatalf("expected a RecipientKYCError for recipient 1, got %v", err)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("want %v, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestKYCCheckRecipientsRejectsMismatchedInputs(t *testing.T) {
	_, _, err := kycCheckRecipients(testStore(t), []Recipient{{AccountID: "CUR-001"}}, []int64{1, 2})

	if !errors.Is(err, apperrors.ErrRecipientShareMismatch) {
		t.Fatalf("expected ErrRecipientShareMismatch, got %v", err)
	}
}
