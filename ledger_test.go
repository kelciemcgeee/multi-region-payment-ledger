package ledger

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestConcurrentSettlementConservationAndIdempotency(t *testing.T) {
	initial := map[string]int64{
		"acct_treasury_us_west": 50_000_000,
		"acct_merchant_01":      1_000_000,
		"acct_merchant_02":      1_000_000,
	}
	eng := NewEngine(initial)

	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			target := "acct_merchant_01"
			if idx%2 == 1 {
				target = "acct_merchant_02"
			}
			_, err := eng.PostTransfer(TransferRequest{
				IdempotencyKey: fmt.Sprintf("pay-%04d", idx%120), // intentional replays
				Region:         "us-west-2",
				DebitAccount:   "acct_treasury_us_west",
				CreditAccount:  target,
				AmountCents:    2500,
				Currency:       "USD",
			})
			if err != nil {
				t.Errorf("unexpected settlement error: %v", err)
			}
		}(i)
	}
	wg.Wait()

	if !eng.VerifyConservation(52_000_000) {
		t.Fatal("double-entry conservation invariant violated")
	}

	// Mutated payload under existing idempotency key must be rejected (HTTP 409 semantics)
	_, err := eng.PostTransfer(TransferRequest{
		IdempotencyKey: "pay-0001",
		Region:         "us-east-1",
		DebitAccount:   "acct_treasury_us_west",
		CreditAccount:  "acct_merchant_02",
		AmountCents:    999999, // tampered amount
		Currency:       "USD",
	})
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}
}

func TestSingleflightReadCoalescing(t *testing.T) {
	eng := NewEngine(map[string]int64{"hot_merchant": 8_500_000})
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			bal := eng.GetBalanceCoalesced("hot_merchant", 15*time.Millisecond)
			if bal != 8_500_000 {
				t.Errorf("unexpected balance %d", bal)
			}
		}()
	}
	wg.Wait()

	_, dbReads, coalesced := eng.Stats()
	if dbReads >= 5 || coalesced < 30 {
		t.Fatalf("expected request coalescing to collapse stampede: dbReads=%d coalesced=%d", dbReads, coalesced)
	}
}
