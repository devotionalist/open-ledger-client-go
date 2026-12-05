// Continuous quorum append/read against openledgerd bookies.
//
// Used with local k8s fault injection (kill one bookie while Qa>=2 still holds).
// Metadata stays in-process (MemoryMetaStore); only the bookie data plane is remote.
//
// Modes (--bench):
//   - write (default): sync or pipeline appends for --duration
//   - read: seed --seed entries, then concurrent ReadEntry for --duration
//
// Write path: --pipeline fills journal group commit; --verify-read uses a
// background worker pool so Confirm/Append stay off the read RTT critical path.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	ledgerclient "github.com/devotionalist/open-ledger-client-go"
)

func main() {
	addrsFlag := flag.String("addrs", "", "comma-separated bookie host:port (required)")
	idsFlag := flag.String("ids", "bookie-0,bookie-1,bookie-2", "comma-separated bookie ids matching --addrs order")
	duration := flag.Duration("duration", 60*time.Second, "how long to run the active bench phase")
	reportEvery := flag.Duration("report", 2*time.Second, "stats interval")
	payloadSize := flag.Int("payload", 64, "append payload bytes")
	e := flag.Uint("e", 3, "ensemble size")
	qw := flag.Uint("qw", 3, "write quorum")
	qa := flag.Uint("qa", 2, "ack quorum")
	retry := flag.Duration("retry", 200*time.Millisecond, "backoff after NotEnoughBookies / transient errors")
	ledgerID := flag.Uint64("ledger", 0, "ledger id (0 = unix nanos)")
	pipeline := flag.Bool("pipeline", false, "use PipelineWriter with concurrent in-flight adds")
	inflight := flag.Int("inflight", 8, "max in-flight adds when --pipeline (must be >= 1)")
	verifyRead := flag.Bool("verify-read", true, "async read-verify each confirmed entry (write bench only)")
	verifyWorkers := flag.Int("verify-workers", 0, "verify-read worker goroutines (0 = max(4, --inflight))")
	bench := flag.String("bench", "write", "write | read")
	seed := flag.Int("seed", 2000, "entries to write before --bench=read")
	readers := flag.Int("readers", 32, "concurrent readers for --bench=read")
	flag.Parse()

	addrs := splitCSV(*addrsFlag)
	ids := splitCSV(*idsFlag)
	if len(addrs) == 0 {
		log.Fatal("--addrs is required")
	}
	if len(addrs) != len(ids) {
		log.Fatalf("--addrs (%d) and --ids (%d) length mismatch", len(addrs), len(ids))
	}
	if int(*e) != len(ids) {
		log.Fatalf("--e=%d must equal number of bookies (%d)", *e, len(ids))
	}
	if *pipeline && *inflight < 1 {
		log.Fatal("--inflight must be >= 1")
	}
	if *bench != "write" && *bench != "read" {
		log.Fatalf("--bench must be write or read, got %q", *bench)
	}
	if *bench == "read" {
		if *seed < 1 {
			log.Fatal("--seed must be >= 1 for --bench=read")
		}
		if *readers < 1 {
			log.Fatal("--readers must be >= 1 for --bench=read")
		}
	}
	quorum := ledgerclient.Quorum{E: uint32(*e), Qw: uint32(*qw), Qa: uint32(*qa)}
	if err := quorum.Validate(); err != nil {
		log.Fatal(err)
	}

	rootCtx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	bookies := map[ledgerclient.BookieID]ledgerclient.Bookie{}
	var closers []*ledgerclient.GRPCBookie
	defer func() {
		for _, c := range closers {
			_ = c.Close()
		}
	}()
	for i, addr := range addrs {
		dialCtx, dialCancel := context.WithTimeout(rootCtx, 15*time.Second)
		b, err := ledgerclient.DialBookie(dialCtx, addr)
		dialCancel()
		if err != nil {
			log.Fatalf("dial %s (%s): %v", ids[i], addr, err)
		}
		closers = append(closers, b)
		bookies[ids[i]] = b
	}

	id := *ledgerID
	if id == 0 {
		id = uint64(time.Now().UnixNano())
	}
	metas := ledgerclient.NewMemoryMetaStore()
	payload := make([]byte, *payloadSize)
	for i := range payload {
		payload[i] = byte(i)
	}

	var writesOK, writesErr, readsOK, readsErr atomic.Uint64
	lacFn := func() int64 { return -1 }
	var closeFn func() (int64, error)

	writeMode := "sync"
	if *pipeline || *bench == "read" {
		writeMode = "pipeline"
	}
	log.Printf("ledger=%d ensemble=%v quorum=E%d/Qw%d/Qa%d bench=%s write_mode=%s inflight=%d verify_read=%v seed=%d readers=%d duration=%s",
		id, ids, quorum.E, quorum.Qw, quorum.Qa, *bench, writeMode, *inflight, *verifyRead, *seed, *readers, *duration)

	stopReport := make(chan struct{})
	go func() {
		t := time.NewTicker(*reportEvery)
		defer t.Stop()
		for {
			select {
			case <-stopReport:
				return
			case <-t.C:
				log.Printf("stats writes_ok=%d writes_err=%d reads_ok=%d reads_err=%d lac=%d",
					writesOK.Load(), writesErr.Load(), readsOK.Load(), readsErr.Load(), lacFn())
			}
		}
	}()

	if *bench == "read" {
		pipeInflight := *inflight
		if pipeInflight < 1 {
			pipeInflight = 32
		}
		w, err := ledgerclient.CreatePipeline(metas, bookies, id, quorum, ids, []byte("traffic-secret"))
		if err != nil {
			log.Fatalf("create pipeline ledger %d: %v", id, err)
		}
		lacFn = w.LAC
		closeFn = w.Close
		log.Printf("seeding %d entries (pipeline inflight=%d)", *seed, pipeInflight)
		seedPipeline(rootCtx, w, payload, pipeInflight, *seed, &writesOK, &writesErr)
		if writesOK.Load() == 0 {
			close(stopReport)
			log.Fatal("seed wrote 0 entries")
		}
		meta, err := metas.Get(id)
		if err != nil {
			log.Fatalf("meta after seed: %v", err)
		}
		maxID := writesOK.Load() - 1
		log.Printf("seed done writes_ok=%d; starting %d readers over entry 0..%d for %s",
			writesOK.Load(), *readers, maxID, *duration)

		benchCtx := rootCtx
		if *duration > 0 {
			var cancelDur context.CancelFunc
			benchCtx, cancelDur = context.WithTimeout(rootCtx, *duration)
			defer cancelDur()
		}
		started := time.Now()
		runReadBench(benchCtx, bookies, meta, maxID, len(payload), *readers, &readsOK, &readsErr)
		elapsed := time.Since(started).Seconds()
		if elapsed <= 0 {
			elapsed = 1
		}
		close(stopReport)
		last, closeErr := closeFn()
		log.Printf("done writes_ok=%d writes_err=%d reads_ok=%d reads_err=%d lac=%d close_last=%d close_err=%v read_qps=%.1f",
			writesOK.Load(), writesErr.Load(), readsOK.Load(), readsErr.Load(), lacFn(), last, closeErr,
			float64(readsOK.Load())/elapsed)
		if readsOK.Load() == 0 {
			os.Exit(3)
		}
		if closeErr != nil {
			os.Exit(4)
		}
		return
	}

	workers := *verifyWorkers
	if workers <= 0 {
		workers = *inflight
		if workers < 4 {
			workers = 4
		}
	}

	var verify *verifyPool
	if *verifyRead {
		verify = startVerifyPool(workers, len(payload), &readsOK, &readsErr, func(entryID uint64) (ledgerclient.Entry, error) {
			meta, err := metas.Get(id)
			if err != nil {
				return ledgerclient.Entry{}, err
			}
			return ledgerclient.ReadEntry(bookies, meta, entryID)
		})
	}

	benchCtx := rootCtx
	if *duration > 0 {
		var cancelDur context.CancelFunc
		benchCtx, cancelDur = context.WithTimeout(rootCtx, *duration)
		defer cancelDur()
	}

	started := time.Now()
	if *pipeline {
		w, err := ledgerclient.CreatePipeline(metas, bookies, id, quorum, ids, []byte("traffic-secret"))
		if err != nil {
			log.Fatalf("create pipeline ledger %d: %v", id, err)
		}
		lacFn = w.LAC
		closeFn = w.Close
		runPipeline(benchCtx, w, payload, *inflight, verify, *retry, *duration, &writesOK, &writesErr)
	} else {
		w, err := ledgerclient.Create(metas, bookies, id, quorum, ids, []byte("traffic-secret"))
		if err != nil {
			log.Fatalf("create ledger %d: %v", id, err)
		}
		lacFn = w.LAC
		closeFn = w.Close
		runSync(benchCtx, w, payload, verify, *retry, *duration, &writesOK, &writesErr)
	}
	if verify != nil {
		verify.Close()
	}
	close(stopReport)

	elapsed := time.Since(started).Seconds()
	if elapsed <= 0 {
		elapsed = 1
	}
	last, closeErr := closeFn()
	log.Printf("done writes_ok=%d writes_err=%d reads_ok=%d reads_err=%d lac=%d close_last=%d close_err=%v write_qps=%.1f",
		writesOK.Load(), writesErr.Load(), readsOK.Load(), readsErr.Load(), lacFn(), last, closeErr,
		float64(writesOK.Load())/elapsed)

	if writesOK.Load() == 0 {
		os.Exit(2)
	}
	if *verifyRead && readsOK.Load() == 0 {
		os.Exit(3)
	}
	if closeErr != nil {
		os.Exit(4)
	}
}

// verifyPool read-checks confirmed entry ids off the write path.
type verifyPool struct {
	ch     chan uint64
	wg     sync.WaitGroup
	closed sync.Once
}

func startVerifyPool(
	workers int,
	payloadLen int,
	readsOK, readsErr *atomic.Uint64,
	readFn func(entryID uint64) (ledgerclient.Entry, error),
) *verifyPool {
	if workers < 1 {
		workers = 1
	}
	p := &verifyPool{ch: make(chan uint64, workers*64)}
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			for entryID := range p.ch {
				entry, err := readFn(entryID)
				if err != nil {
					readsErr.Add(1)
					continue
				}
				if len(entry.Payload) != payloadLen {
					readsErr.Add(1)
					log.Printf("payload length mismatch entry=%d", entryID)
					continue
				}
				readsOK.Add(1)
			}
		}()
	}
	return p
}

func (p *verifyPool) Submit(entryID uint64) {
	if p == nil {
		return
	}
	p.ch <- entryID
}

func (p *verifyPool) Close() {
	if p == nil {
		return
	}
	p.closed.Do(func() {
		close(p.ch)
		p.wg.Wait()
	})
}

func runSync(
	ctx context.Context,
	w *ledgerclient.Writer,
	payload []byte,
	verify *verifyPool,
	retry time.Duration,
	duration time.Duration,
	writesOK, writesErr *atomic.Uint64,
) {
	deadline := time.Now().Add(duration)
	for ctx.Err() == nil {
		if duration > 0 && time.Now().After(deadline) {
			break
		}
		entryID, err := w.Append(payload)
		if err != nil {
			writesErr.Add(1)
			if ledgerclient.KindOf(err) == ledgerclient.KindFenced {
				log.Printf("fenced at entry attempt: %v", err)
				return
			}
			time.Sleep(retry)
			continue
		}
		writesOK.Add(1)
		verify.Submit(entryID)
	}
}

func runPipeline(
	ctx context.Context,
	w *ledgerclient.PipelineWriter,
	payload []byte,
	inflight int,
	verify *verifyPool,
	retry time.Duration,
	duration time.Duration,
	writesOK, writesErr *atomic.Uint64,
) {
	deadline := time.Now().Add(duration)
	pending := make([]uint64, 0, inflight)

	confirmOne := func() bool {
		if len(pending) == 0 {
			return true
		}
		entryID := pending[0]
		_, err := w.Confirm(entryID)
		pending = pending[1:]
		if err != nil {
			writesErr.Add(1)
			if ledgerclient.KindOf(err) == ledgerclient.KindFenced {
				log.Printf("fenced at confirm entry=%d: %v", entryID, err)
				return false
			}
			// Drop failed id; next Submit continues from writer.next (id already consumed).
			time.Sleep(retry)
			return true
		}
		writesOK.Add(1)
		verify.Submit(entryID)
		return true
	}

	for ctx.Err() == nil {
		if duration > 0 && time.Now().After(deadline) {
			break
		}
		for len(pending) < inflight && ctx.Err() == nil {
			if duration > 0 && time.Now().After(deadline) {
				break
			}
			entryID, err := w.Submit(payload)
			if err != nil {
				writesErr.Add(1)
				if ledgerclient.KindOf(err) == ledgerclient.KindFenced {
					log.Printf("fenced at submit: %v", err)
					goto drain
				}
				time.Sleep(retry)
				break
			}
			pending = append(pending, entryID)
		}
		if len(pending) == 0 {
			time.Sleep(retry)
			continue
		}
		if !confirmOne() {
			goto drain
		}
	}

drain:
	for len(pending) > 0 {
		if !confirmOne() {
			// abandon remainder so Close can succeed
			for _, id := range pending {
				_ = w.Abandon(id)
			}
			pending = nil
			break
		}
	}
}

func seedPipeline(
	ctx context.Context,
	w *ledgerclient.PipelineWriter,
	payload []byte,
	inflight int,
	n int,
	writesOK, writesErr *atomic.Uint64,
) {
	pending := make([]uint64, 0, inflight)
	confirmOne := func() bool {
		if len(pending) == 0 {
			return true
		}
		entryID := pending[0]
		_, err := w.Confirm(entryID)
		pending = pending[1:]
		if err != nil {
			writesErr.Add(1)
			if ledgerclient.KindOf(err) == ledgerclient.KindFenced {
				log.Printf("fenced at seed confirm entry=%d: %v", entryID, err)
				return false
			}
			return true
		}
		writesOK.Add(1)
		return true
	}
	for int(writesOK.Load())+len(pending) < n && ctx.Err() == nil {
		for len(pending) < inflight && int(writesOK.Load())+len(pending) < n && ctx.Err() == nil {
			entryID, err := w.Submit(payload)
			if err != nil {
				writesErr.Add(1)
				if ledgerclient.KindOf(err) == ledgerclient.KindFenced {
					log.Printf("fenced at seed submit: %v", err)
					goto drain
				}
				time.Sleep(50 * time.Millisecond)
				break
			}
			pending = append(pending, entryID)
		}
		if len(pending) == 0 {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if !confirmOne() {
			goto drain
		}
	}
drain:
	for len(pending) > 0 {
		if !confirmOne() {
			for _, id := range pending {
				_ = w.Abandon(id)
			}
			break
		}
	}
}

func runReadBench(
	ctx context.Context,
	bookies map[ledgerclient.BookieID]ledgerclient.Bookie,
	meta ledgerclient.LedgerMeta,
	maxEntryID uint64,
	payloadLen int,
	readers int,
	readsOK, readsErr *atomic.Uint64,
) {
	var wg sync.WaitGroup
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(reader int) {
			defer wg.Done()
			var next uint64
			if maxEntryID > 0 {
				next = uint64(reader) % (maxEntryID + 1)
			}
			for ctx.Err() == nil {
				entryID := next
				if maxEntryID > 0 {
					next++
					if next > maxEntryID {
						next = 0
					}
				}
				entry, err := ledgerclient.ReadEntry(bookies, meta, entryID)
				if err != nil {
					readsErr.Add(1)
					continue
				}
				if len(entry.Payload) != payloadLen {
					readsErr.Add(1)
					continue
				}
				readsOK.Add(1)
			}
		}(r)
	}
	wg.Wait()
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
