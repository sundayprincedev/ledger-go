package jobs

import (
	"testing"

	"github.com/sundayprincedev/ledger/internal/constants"
	"github.com/sundayprincedev/ledger/internal/ledger"
	"github.com/sundayprincedev/ledger/internal/money"
)

func netEffects(lines []ledger.Line) map[string]int64 {
	net := make(map[string]int64)
	for _, line := range lines {
		if line.Direction == ledger.Credit {
			net[line.AccountID] += line.Amount
		} else {
			net[line.AccountID] -= line.Amount
		}
	}
	return net
}

func line(account string, direction ledger.Direction, amount int64, counterparty string) ledger.Line {
	return ledger.Line{
		AccountID:    account,
		Direction:    direction,
		Amount:       amount,
		CurrencyCode: "NGN",
		Reference:    ledger.Reference{JobID: "job-1", CounterpartyAccountID: counterparty},
	}
}

func assertLines(t *testing.T, got, want []ledger.Line) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("expected %d lines, got %d: %+v", len(want), len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("line %d:\nwant %+v\ngot  %+v", i, want[i], got[i])
		}
	}
}

func TestBuildDirectEntryWithHouseCut(t *testing.T) {
	intent := testIntent()
	shares, err := money.SplitHouseCut(intent.Amount)
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	house, receiver, total := shares[0], shares[1], shares[0]+shares[1]
	if house <= 0 {
		t.Fatalf("this test needs a transfer above the threshold, got house share %d", house)
	}

	entry, err := buildDirectEntry(testStore(t), "job-1", intent, shares)
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	if entry.ID != "job-1" {
		t.Fatalf("entry id should be the job id, got %q", entry.ID)
	}

	assertLines(t, entry.Lines, []ledger.Line{
		line("CUR-001", ledger.Debit, total, "SUSPENSE-NGN"),
		line("SUSPENSE-NGN", ledger.Credit, total, "CUR-001"),
		line("HOUSE-NGN", ledger.Credit, house, "SUSPENSE-NGN"),
		line("SUSPENSE-NGN", ledger.Debit, house, "HOUSE-NGN"),
		line("CUR-004", ledger.Credit, receiver, "SUSPENSE-NGN"),
		line("SUSPENSE-NGN", ledger.Debit, receiver, "CUR-004"),
	})

	if err := entry.Validate(); err != nil {
		t.Fatalf("a built entry must validate: %v", err)
	}

	net := netEffects(entry.Lines)
	if net["CUR-001"] != -intent.Amount {
		t.Fatalf("sender should lose exactly the amount, net %d", net["CUR-001"])
	}
	if net["HOUSE-NGN"] != house {
		t.Fatalf("house should gain its share %d, net %d", house, net["HOUSE-NGN"])
	}
	if net["CUR-004"] != receiver {
		t.Fatalf("receiver should gain its share %d, net %d", receiver, net["CUR-004"])
	}
	if net["SUSPENSE-NGN"] != 0 {
		t.Fatalf("suspense must end at zero, net %d", net["SUSPENSE-NGN"])
	}
}

func TestBuildDirectEntryWithoutHouseCut(t *testing.T) {
	intent := testIntent()
	intent.Amount = constants.HouseFeeThreshold
	shares, err := money.SplitHouseCut(intent.Amount)
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if shares[0] != 0 {
		t.Fatalf("this test needs a transfer with no cut, got house share %d", shares[0])
	}

	entry, err := buildDirectEntry(testStore(t), "job-1", intent, shares)
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	assertLines(t, entry.Lines, []ledger.Line{
		line("CUR-001", ledger.Debit, intent.Amount, "SUSPENSE-NGN"),
		line("SUSPENSE-NGN", ledger.Credit, intent.Amount, "CUR-001"),
		line("CUR-004", ledger.Credit, intent.Amount, "SUSPENSE-NGN"),
		line("SUSPENSE-NGN", ledger.Debit, intent.Amount, "CUR-004"),
	})

	if err := entry.Validate(); err != nil {
		t.Fatalf("a built entry must validate: %v", err)
	}

	net := netEffects(entry.Lines)
	if _, touched := net["HOUSE-NGN"]; touched {
		t.Fatal("a transfer with no cut must not touch the house account")
	}
	if net["CUR-001"] != -intent.Amount || net["CUR-004"] != intent.Amount || net["SUSPENSE-NGN"] != 0 {
		t.Fatalf("unexpected net effects: %+v", net)
	}
}

func crossLine(account string, direction ledger.Direction, amount int64, currency, counterparty string) ledger.Line {
	return ledger.Line{
		AccountID:    account,
		Direction:    direction,
		Amount:       amount,
		CurrencyCode: currency,
		Reference:    ledger.Reference{JobID: "job-1", CounterpartyAccountID: counterparty},
	}
}

func TestBuildCrossCurrencyEntryWithHouseCut(t *testing.T) {
	intent := crossCurrencyIntent()
	shares, err := money.SplitHouseCut(intent.Amount)
	if err != nil {
		t.Fatalf("split: %v", err)
	}

	entry, err := buildCrossCurrencyEntry(fxTestStore(t), "job-1", intent, shares, "USD", 39)
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	assertLines(t, entry.Lines, []ledger.Line{
		crossLine("CUR-001", ledger.Debit, 60000, "NGN", "FX-NGN"),
		crossLine("HOUSE-NGN", ledger.Credit, 1200, "NGN", "CUR-001"),
		crossLine("FX-NGN", ledger.Credit, 58800, "NGN", "CUR-001"),
		crossLine("FX-USD", ledger.Debit, 39, "USD", "CUR-005"),
		crossLine("CUR-005", ledger.Credit, 39, "USD", "FX-USD"),
	})
	if err := entry.Validate(); err != nil {
		t.Fatalf("each currency must balance on its own: %v", err)
	}
}

func TestBuildCrossCurrencyEntryWithoutHouseCut(t *testing.T) {
	intent := crossCurrencyIntent()
	intent.Amount = 9000
	shares, err := money.SplitHouseCut(intent.Amount)
	if err != nil {
		t.Fatalf("split: %v", err)
	}

	entry, err := buildCrossCurrencyEntry(fxTestStore(t), "job-1", intent, shares, "USD", 6)
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	assertLines(t, entry.Lines, []ledger.Line{
		crossLine("CUR-001", ledger.Debit, 9000, "NGN", "FX-NGN"),
		crossLine("FX-NGN", ledger.Credit, 9000, "NGN", "CUR-001"),
		crossLine("FX-USD", ledger.Debit, 6, "USD", "CUR-005"),
		crossLine("CUR-005", ledger.Credit, 6, "USD", "FX-USD"),
	})
	if err := entry.Validate(); err != nil {
		t.Fatalf("each currency must balance on its own: %v", err)
	}
}

func TestBuildBulkEntryPaysOnlyThePassedRecipientsThroughSuspense(t *testing.T) {
	intent := Intent{
		Type:          OpBulkTransfer,
		FromAccountID: "CUR-001",
		CurrencyCode:  "NGN",
		Amount:        400000,
		Recipients:    []Recipient{{AccountID: "CUR-004", Weight: 600}, {AccountID: "CUR-003", Weight: 400}},
	}

	entry, err := buildBulkEntry(testStore(t), "job-1", intent, []int64{240000, 160000}, []int{1})
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	assertLines(t, entry.Lines, []ledger.Line{
		line("CUR-001", ledger.Debit, 160000, "SUSPENSE-NGN"),
		line("SUSPENSE-NGN", ledger.Credit, 160000, "CUR-001"),
		line("CUR-003", ledger.Credit, 160000, "SUSPENSE-NGN"),
		line("SUSPENSE-NGN", ledger.Debit, 160000, "CUR-003"),
	})
	if err := entry.Validate(); err != nil {
		t.Fatalf("the entry must balance: %v", err)
	}
	net := netEffects(entry.Lines)
	if net["CUR-001"] != -160000 || net["CUR-003"] != 160000 || net["SUSPENSE-NGN"] != 0 {
		t.Fatalf("unexpected net effects: %v", net)
	}
}

func TestBuildBulkEntryForEveryoneHasTwoLinesPerRecipientPlusTwo(t *testing.T) {
	intent := Intent{
		Type:          OpBulkTransfer,
		FromAccountID: "CUR-001",
		CurrencyCode:  "NGN",
		Amount:        100001,
		Recipients:    []Recipient{{AccountID: "CUR-004", Weight: 500}, {AccountID: "CUR-003", Weight: 500}},
	}

	entry, err := buildBulkEntry(testStore(t), "job-1", intent, []int64{50001, 50000}, []int{0, 1})
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	if len(entry.Lines) != 6 {
		t.Fatalf("want 6 lines, got %d", len(entry.Lines))
	}
	if net := netEffects(entry.Lines); net["CUR-001"] != -100001 || net["CUR-004"] != 50001 || net["CUR-003"] != 50000 || net["SUSPENSE-NGN"] != 0 {
		t.Fatalf("unexpected net effects: %v", net)
	}
}
