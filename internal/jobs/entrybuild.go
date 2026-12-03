package jobs

import (
	"time"

	"github.com/sundayprincedev/ledger/internal/accounts"
	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/ledger"
)

func buildDirectEntry(store *ledger.AccountStore, jobID string, intent Intent, splitCut []int64) (ledger.Entry, error) {
	totalDebitAmount := splitCut[0] + splitCut[1]

	entryLines := make([]ledger.Line, 0, 6)

	suspenseProfile, suspenseErr := store.FindByKind(accounts.KindSuspense, intent.CurrencyCode)
	if suspenseErr != nil {
		return ledger.Entry{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepBuildEntry, Err: suspenseErr}
	}

	fromSuspenseAccount := &accounts.Suspense{
		Account: accounts.Account{
			BaseAccount: accounts.BaseAccount{
				AccountID:    suspenseProfile.ID,
				Kind:         suspenseProfile.Kind,
				CurrencyCode: suspenseProfile.CurrencyCode,
			},
		},
	}

	fromUserDebitedLine := ledger.Line{
		AccountID:    intent.FromAccountID,
		Direction:    ledger.Debit,
		Amount:       totalDebitAmount,
		CurrencyCode: intent.CurrencyCode,
		Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: fromSuspenseAccount.AccountID},
	}
	entryLines = append(entryLines, fromUserDebitedLine)

	suspenseCreditedFromUserLine := ledger.Line{
		AccountID:    fromSuspenseAccount.AccountID,
		Direction:    ledger.Credit,
		Amount:       totalDebitAmount,
		CurrencyCode: intent.CurrencyCode,
		Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: intent.FromAccountID},
	}
	entryLines = append(entryLines, suspenseCreditedFromUserLine)

	if splitCut[0] > 0 {
		houseProfile, houseErr := store.FindByKind(accounts.KindHouse, intent.CurrencyCode)
		if houseErr != nil {
			return ledger.Entry{}, &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepBuildEntry, Err: houseErr}
		}

		toHouseAccount := &accounts.House{
			Account: accounts.Account{
				BaseAccount: accounts.BaseAccount{
					AccountID:    houseProfile.ID,
					Kind:         houseProfile.Kind,
					CurrencyCode: houseProfile.CurrencyCode,
				},
			},
		}

		houseCreditedFromSuspenseLine := ledger.Line{
			AccountID:    toHouseAccount.AccountID,
			Direction:    ledger.Credit,
			Amount:       splitCut[0],
			CurrencyCode: intent.CurrencyCode,
			Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: fromSuspenseAccount.AccountID},
		}
		entryLines = append(entryLines, houseCreditedFromSuspenseLine)

		suspenseDebitedToHouseLine := ledger.Line{
			AccountID:    fromSuspenseAccount.AccountID,
			Direction:    ledger.Debit,
			Amount:       splitCut[0],
			CurrencyCode: intent.CurrencyCode,
			Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: toHouseAccount.AccountID},
		}
		entryLines = append(entryLines, suspenseDebitedToHouseLine)
	}

	toUserCreditedFromSuspenseLine := ledger.Line{
		AccountID:    intent.ToAccountID,
		Direction:    ledger.Credit,
		Amount:       splitCut[1],
		CurrencyCode: intent.CurrencyCode,
		Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: fromSuspenseAccount.AccountID},
	}
	entryLines = append(entryLines, toUserCreditedFromSuspenseLine)

	suspenseDebitedToUserLine := ledger.Line{
		AccountID:    fromSuspenseAccount.AccountID,
		Direction:    ledger.Debit,
		Amount:       splitCut[1],
		CurrencyCode: intent.CurrencyCode,
		Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: intent.ToAccountID},
	}
	entryLines = append(entryLines, suspenseDebitedToUserLine)

	return ledger.Entry{
		ID:        jobID,
		Timestamp: time.Now(),
		Lines:     entryLines,
	}, nil
}

func systemAccountID(store *ledger.AccountStore, jobID string, kind accounts.Kind, currencyCode string) (string, error) {
	profile, err := store.FindByKind(kind, currencyCode)
	if err != nil {
		return "", &apperrors.JobPipelineError{JobID: jobID, Step: apperrors.PipelineStepBuildEntry, Err: err}
	}
	return profile.ID, nil
}

func buildCrossCurrencyEntry(store *ledger.AccountStore, jobID string, intent Intent, splitCut []int64, receiverCurrency string, receiverAmount int64) (ledger.Entry, error) {
	entryLines := make([]ledger.Line, 0, 5)

	fxFromID, err := systemAccountID(store, jobID, accounts.KindFXPosition, intent.CurrencyCode)
	if err != nil {
		return ledger.Entry{}, err
	}
	fxToID, err := systemAccountID(store, jobID, accounts.KindFXPosition, receiverCurrency)
	if err != nil {
		return ledger.Entry{}, err
	}

	entryLines = append(entryLines, ledger.Line{
		AccountID:    intent.FromAccountID,
		Direction:    ledger.Debit,
		Amount:       splitCut[0] + splitCut[1],
		CurrencyCode: intent.CurrencyCode,
		Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: fxFromID},
	})

	if splitCut[0] > 0 {
		houseID, err := systemAccountID(store, jobID, accounts.KindHouse, intent.CurrencyCode)
		if err != nil {
			return ledger.Entry{}, err
		}
		entryLines = append(entryLines, ledger.Line{
			AccountID:    houseID,
			Direction:    ledger.Credit,
			Amount:       splitCut[0],
			CurrencyCode: intent.CurrencyCode,
			Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: intent.FromAccountID},
		})
	}

	entryLines = append(entryLines,
		ledger.Line{
			AccountID:    fxFromID,
			Direction:    ledger.Credit,
			Amount:       splitCut[1],
			CurrencyCode: intent.CurrencyCode,
			Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: intent.FromAccountID},
		},
		ledger.Line{
			AccountID:    fxToID,
			Direction:    ledger.Debit,
			Amount:       receiverAmount,
			CurrencyCode: receiverCurrency,
			Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: intent.ToAccountID},
		},
		ledger.Line{
			AccountID:    intent.ToAccountID,
			Direction:    ledger.Credit,
			Amount:       receiverAmount,
			CurrencyCode: receiverCurrency,
			Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: fxToID},
		},
	)

	return ledger.Entry{
		ID:        jobID,
		Timestamp: time.Now(),
		Lines:     entryLines,
	}, nil
}

func buildBulkEntry(store *ledger.AccountStore, jobID string, intent Intent, shares []int64, passed []int) (ledger.Entry, error) {
	suspenseID, err := systemAccountID(store, jobID, accounts.KindSuspense, intent.CurrencyCode)
	if err != nil {
		return ledger.Entry{}, err
	}

	var paidTotal int64
	for _, index := range passed {
		paidTotal += shares[index]
	}

	entryLines := make([]ledger.Line, 0, 2+2*len(passed))
	entryLines = append(entryLines,
		ledger.Line{
			AccountID:    intent.FromAccountID,
			Direction:    ledger.Debit,
			Amount:       paidTotal,
			CurrencyCode: intent.CurrencyCode,
			Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: suspenseID},
		},
		ledger.Line{
			AccountID:    suspenseID,
			Direction:    ledger.Credit,
			Amount:       paidTotal,
			CurrencyCode: intent.CurrencyCode,
			Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: intent.FromAccountID},
		},
	)

	for _, index := range passed {
		recipient := intent.Recipients[index]
		entryLines = append(entryLines,
			ledger.Line{
				AccountID:    recipient.AccountID,
				Direction:    ledger.Credit,
				Amount:       shares[index],
				CurrencyCode: intent.CurrencyCode,
				Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: suspenseID},
			},
			ledger.Line{
				AccountID:    suspenseID,
				Direction:    ledger.Debit,
				Amount:       shares[index],
				CurrencyCode: intent.CurrencyCode,
				Reference:    ledger.Reference{JobID: jobID, CounterpartyAccountID: recipient.AccountID},
			},
		)
	}

	return ledger.Entry{
		ID:        jobID,
		Timestamp: time.Now(),
		Lines:     entryLines,
	}, nil
}
