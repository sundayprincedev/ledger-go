package constants

const (
	HouseFeeWeight    int64 = 20
	HouseFeeThreshold int64 = 10000
)

// All these are in their respective currency's smallest unit.
var AmountThresholdPerCurrency = map[string]int64{
	"USD": 1_000,
	"NGN": 1_000,
	"EUR": 1_000,
	"GBP": 1_000,
	"JPY": 1_000,
	"CAD": 1_000,
	"AUD": 1_000,
}

var AmountThresholdPerCurrencyForBulkTransfer = map[string]int64{
	"USD": 10_000,
	"NGN": 10_000,
	"EUR": 10_000,
	"GBP": 10_000,
	"JPY": 10_000,
	"CAD": 10_000,
	"AUD": 10_000,
}
