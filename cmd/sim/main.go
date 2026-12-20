package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	ledger "github.com/kelciemcgee/multi-region-payment-ledger"
)

func main() {
	eng := ledger.NewEngine(map[string]int64{
		"reserve_us_west_2": 500_000_000,
		"reserve_us_east_1": 500_000_000,
		"merchant_pool_a":   0,
		"merchant_pool_b":   0,
	})

	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			region := "us-west-2"
			src := "reserve_us_west_2"
			dst := "merchant_pool_a"
			if n%2 == 1 {
				region = "us-east-1"
				src = "reserve_us_east_1"
				dst = "merchant_pool_b"
			}
			_, _ = eng.PostTransfer(ledger.TransferRequest{
				IdempotencyKey: fmt.Sprintf("tx-idem-%04d", n),
				Region:         region,
				DebitAccount:   src,
				CreditAccount:  dst,
				AmountCents:    12500,
				Currency:       "USD",
			})
			_ = eng.GetBalanceCoalesced(dst, 2*time.Millisecond)
		}(i)
	}
	wg.Wait()

	txCount, dbReads, coalesced := eng.Stats()
	summary := map[string]any{
		"committed_transfers":       txCount,
		"conservation_verified":     eng.VerifyConservation(1_000_000_000),
		"underlying_storage_reads":  dbReads,
		"coalesced_stampede_reads":  coalesced,
		"simulation_wall_time_ms":   time.Since(start).Milliseconds(),
	}

	_ = os.MkdirAll("output", 0o755)
	raw, _ := json.MarshalIndent(summary, "", "  ")
	_ = os.WriteFile(filepath.Join("output", "settlement_simulation.json"), raw, 0o644)
	fmt.Println(string(raw))
}
