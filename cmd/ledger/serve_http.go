package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"time"

	"github.com/sundayprincedev/ledger/internal/constants"
	"github.com/sundayprincedev/ledger/internal/data"
	apperrors "github.com/sundayprincedev/ledger/internal/errors"
	"github.com/sundayprincedev/ledger/internal/faults"
)

const maxBodyBytes = 1 << 20

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/events", s.handleEvents)
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, s.snapshot())
	})
	mux.HandleFunc("GET /api/journal", s.handleJournal)
	mux.HandleFunc("GET /api/errors", s.handleErrors)
	mux.HandleFunc("GET /api/seed", s.handleGetSeed)
	mux.HandleFunc("PUT /api/seed", s.handlePutSeed)
	mux.HandleFunc("GET /api/rules", handleRules)

	mux.HandleFunc("POST /api/run", s.action(s.run))
	mux.HandleFunc("POST /api/crash", s.action(func() error { return s.crash("process killed (SIGKILL)") }))
	mux.HandleFunc("POST /api/stop", s.action(s.stop))
	mux.HandleFunc("POST /api/start", s.action(s.restart))
	mux.HandleFunc("POST /api/rebuild", s.action(s.rebuild))
	mux.HandleFunc("POST /api/damage", s.action(s.damage))
	mux.HandleFunc("POST /api/restore", s.action(s.restore))
	mux.HandleFunc("POST /api/wipe", s.action(s.wipe))
	mux.HandleFunc("POST /api/faults/{name}", func(w http.ResponseWriter, r *http.Request) {
		respond(w, s.toggleFault(faults.Name(r.PathValue("name"))))
	})
	mux.HandleFunc("POST /api/wrong-balance/{account}", func(w http.ResponseWriter, r *http.Request) {
		respond(w, s.wrongBalance(r.PathValue("account")))
	})

	if s.cfg.uiDir != "" {
		mux.Handle("/", http.FileServer(http.Dir(s.cfg.uiDir)))
	}
	return mux
}

func (s *server) action(fn func() error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		respond(w, fn())
	}
}

func (s *server) handleEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")

	ch, backlog, state := s.hub.subscribe()
	defer s.hub.unsubscribe(ch)

	writeEvent(w, "backlog", backlog)
	if len(state) > 0 {
		writeEvent(w, "state", state)
	}
	flusher.Flush()

	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-keepalive.C:
			_, _ = w.Write([]byte(": ping\n\n"))
			flusher.Flush()
		case ev, open := <-ch:
			if !open {
				return
			}
			writeEvent(w, ev.name, ev.data)
			flusher.Flush()
		}
	}
}

func writeEvent(w http.ResponseWriter, name string, data []byte) {
	_, _ = w.Write([]byte("event: " + name + "\ndata: "))
	_, _ = w.Write(data)
	_, _ = w.Write([]byte("\n\n"))
}

func (s *server) handleJournal(w http.ResponseWriter, r *http.Request) {
	records, err := scanJournal(s.journalPath())
	if err != nil {
		respond(w, err)
		return
	}
	writeJSON(w, http.StatusOK, records)
}

func (s *server) handleErrors(w http.ResponseWriter, r *http.Request) {
	raw, err := os.ReadFile(s.eledgerPath())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		respond(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(raw)
}

func (s *server) handleGetSeed(w http.ResponseWriter, r *http.Request) {
	seed, err := data.Load(s.seedPath())
	if err != nil {
		respond(w, err)
		return
	}
	writeJSON(w, http.StatusOK, seed)
}

func (s *server) handlePutSeed(w http.ResponseWriter, r *http.Request) {
	var seed data.SeedData
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err := decoder.Decode(&seed); err != nil {
		respond(w, &apperrors.ServeError{Step: apperrors.ServeStepDecode, Err: err})
		return
	}
	respond(w, s.applySeed(seed))
}

type tierView struct {
	Tier    int   `json:"tier"`
	Send    int64 `json:"send"`
	Receive int64 `json:"receive"`
}

type minimumView struct {
	Single int64 `json:"single"`
	Bulk   int64 `json:"bulk"`
}

type rulesView struct {
	Tiers             []tierView             `json:"tiers"`
	FXPerUSD          map[string]float64     `json:"fx_per_usd"`
	Minimums          map[string]minimumView `json:"minimums"`
	HouseFeePerMille  int64                  `json:"house_fee_per_mille"`
	HouseFeeThreshold int64                  `json:"house_fee_threshold"`
}

func handleRules(w http.ResponseWriter, r *http.Request) {
	view := rulesView{
		FXPerUSD:          make(map[string]float64, len(constants.FXPerBase)),
		Minimums:          make(map[string]minimumView, len(constants.AmountThresholdPerCurrency)),
		HouseFeePerMille:  constants.HouseFeeWeight,
		HouseFeeThreshold: constants.HouseFeeThreshold,
	}
	for _, tier := range []constants.KYCTier{constants.TierOne, constants.TierTwo, constants.TierThree} {
		limits, _ := constants.LimitsFor(tier)
		view.Tiers = append(view.Tiers, tierView{Tier: int(tier), Send: limits.SingleTransferLimit, Receive: limits.SingleReceiveLimit})
	}
	for code, rate := range constants.FXPerBase {
		view.FXPerUSD[code] = float64(rate) / float64(constants.FXRateScale)
	}
	for code, single := range constants.AmountThresholdPerCurrency {
		view.Minimums[code] = minimumView{Single: single, Bulk: constants.AmountThresholdPerCurrencyForBulkTransfer[code]}
	}
	writeJSON(w, http.StatusOK, view)
}

func respond(w http.ResponseWriter, err error) {
	if err == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, statusFor(err), map[string]string{"error": err.Error()})
}

func statusFor(err error) int {
	switch {
	case errors.Is(err, apperrors.ErrServerDown),
		errors.Is(err, apperrors.ErrServerBusy),
		errors.Is(err, apperrors.ErrQueueFull),
		errors.Is(err, apperrors.ErrAlreadyDamaged),
		errors.Is(err, apperrors.ErrNothingToDamage),
		errors.Is(err, apperrors.ErrNothingToRestore):
		return http.StatusConflict
	case errors.Is(err, apperrors.ErrUnknownFault),
		errors.Is(err, apperrors.ErrUnknownAccount):
		return http.StatusNotFound
	}
	var serveErr *apperrors.ServeError
	if errors.As(err, &serveErr) && serveErr.Step == apperrors.ServeStepDecode {
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
