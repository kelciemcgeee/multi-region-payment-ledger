package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrInsufficientFunds   = errors.New("ledger: insufficient available balance")
	ErrIdempotencyConflict = errors.New("ledger: idempotency key reused with mutated parameters")
	ErrInvalidAmount       = errors.New("ledger: transfer amount must be positive")
	ErrSameAccount         = errors.New("ledger: debit and credit accounts must differ")
)

type TransferRequest struct {
	IdempotencyKey string
	Region         string
	DebitAccount   string
	CreditAccount  string
	AmountCents    int64
	Currency       string
}

type JournalEntry struct {
	TxID           string    `json:"tx_id"`
	IdempotencyKey string    `json:"idempotency_key"`
	Region         string    `json:"region"`
	DebitAccount   string    `json:"debit_account"`
	CreditAccount  string    `json:"credit_account"`
	AmountCents    int64     `json:"amount_cents"`
	Currency       string    `json:"currency"`
	CommittedAt    time.Time `json:"committed_at"`
}

type idemRecord struct {
	payloadHash string
	entry       JournalEntry
}

type inflightCall struct {
	wg  sync.WaitGroup
	val int64
}

// Engine implements an atomic double-entry settlement ledger with singleflight balance read coalescing.
type Engine struct {
	mu       sync.RWMutex
	balances map[string]int64
	journal  []JournalEntry
	idem     map[string]idemRecord

	cacheMu  sync.Mutex
	inflight map[string]*inflightCall
	dbReads  atomic.Uint64
	cacheCoalesced atomic.Uint64
}

func NewEngine(initialBalances map[string]int64) *Engine {
	bal := make(map[string]int64, len(initialBalances))
	for k, v := range initialBalances {
		bal[k] = v
	}
	return &Engine{
		balances: bal,
		idem:     make(map[string]idemRecord),
		inflight: make(map[string]*inflightCall),
	}
}

func fingerprint(req TransferRequest) string {
	raw := fmt.Sprintf("%s|%s|%d|%s", req.DebitAccount, req.CreditAccount, req.AmountCents, req.Currency)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// PostTransfer executes an atomic double-entry settlement with strict idempotency replay safety.
func (e *Engine) PostTransfer(req TransferRequest) (JournalEntry, error) {
	if req.AmountCents <= 0 {
		return JournalEntry{}, ErrInvalidAmount
	}
	if req.DebitAccount == req.CreditAccount {
		return JournalEntry{}, ErrSameAccount
	}
	fp := fingerprint(req)

	e.mu.Lock()
	defer e.mu.Unlock()

	if existing, ok := e.idem[req.IdempotencyKey]; ok {
		if existing.payloadHash != fp {
			return JournalEntry{}, ErrIdempotencyConflict
		}
		return existing.entry, nil
	}

	if e.balances[req.DebitAccount] < req.AmountCents {
		return JournalEntry{}, ErrInsufficientFunds
	}

	e.balances[req.DebitAccount] -= req.AmountCents
	e.balances[req.CreditAccount] += req.AmountCents

	entry := JournalEntry{
		TxID:           fmt.Sprintf("tx_%06d", len(e.journal)+1),
		IdempotencyKey: req.IdempotencyKey,
		Region:         req.Region,
		DebitAccount:   req.DebitAccount,
		CreditAccount:  req.CreditAccount,
		AmountCents:    req.AmountCents,
		Currency:       req.Currency,
		CommittedAt:    time.Now().UTC(),
	}
	e.journal = append(e.journal, entry)
	if req.IdempotencyKey != "" {
		e.idem[req.IdempotencyKey] = idemRecord{payloadHash: fp, entry: entry}
	}
	return entry, nil
}

// GetBalanceCoalesced collapses concurrent hot-account balance lookups into a single underlying read.
func (e *Engine) GetBalanceCoalesced(accountID string, simulatedReadDelay time.Duration) int64 {
	e.cacheMu.Lock()
	if call, exists := e.inflight[accountID]; exists {
		e.cacheMu.Unlock()
		e.cacheCoalesced.Add(1)
		call.wg.Wait()
		return call.val
	}
	call := &inflightCall{}
	call.wg.Add(1)
	e.inflight[accountID] = call
	e.cacheMu.Unlock()

	if simulatedReadDelay > 0 {
		time.Sleep(simulatedReadDelay)
	}
	e.dbReads.Add(1)
	e.mu.RLock()
	val := e.balances[accountID]
	e.mu.RUnlock()

	call.val = val
	call.wg.Done()

	e.cacheMu.Lock()
	delete(e.inflight, accountID)
	e.cacheMu.Unlock()
	return val
}

// VerifyConservation checks that total system funds remain strictly invariant across all journal postings.
func (e *Engine) VerifyConservation(expectedTotalCents int64) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var sum int64
	for _, v := range e.balances {
		sum += v
	}
	return sum == expectedTotalCents
}

func (e *Engine) Stats() (journalCount int, underlyingReads uint64, coalescedReads uint64) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.journal), e.dbReads.Load(), e.cacheCoalesced.Load()
}
