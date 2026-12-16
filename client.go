package ledgerclient

import (
	"bytes"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
)

const (
	casAttempts      = 16
	recoverReadBatch = 64
	// envQwTail overrides max concurrent Qw fanouts still draining after Qa return.
	envQwTail = "OPENLEDGER_QW_TAIL"
)

// qwTailGate caps in-flight write-set fanouts whose Qw tails may outlive Qa return.
// Matches the Rust client: acquire before spawning AddEntry workers; release when
// the last worker of that fanout finishes.
type qwTailGate struct {
	max      int
	inflight int
	mu       sync.Mutex
	cv       *sync.Cond
}

func newQwTailGate(max int) *qwTailGate {
	if max < 1 {
		max = 1
	}
	g := &qwTailGate{max: max}
	g.cv = sync.NewCond(&g.mu)
	return g
}

func (g *qwTailGate) acquire() {
	g.mu.Lock()
	for g.inflight >= g.max {
		g.cv.Wait()
	}
	g.inflight++
	g.mu.Unlock()
}

func (g *qwTailGate) release() {
	g.mu.Lock()
	if g.inflight > 0 {
		g.inflight--
	}
	g.cv.Signal()
	g.mu.Unlock()
}

func defaultQwTailSlots() int {
	n := runtime.NumCPU() * 4
	if n < 128 {
		n = 128
	}
	return n
}

var qwTailGateOnce sync.Once
var qwTailGateInst *qwTailGate

func getQwTailGate() *qwTailGate {
	qwTailGateOnce.Do(func() {
		max := defaultQwTailSlots()
		if s := os.Getenv(envQwTail); s != "" {
			if n, err := strconv.Atoi(s); err == nil && n > 0 {
				max = n
			}
		}
		qwTailGateInst = newQwTailGate(max)
	})
	return qwTailGateInst
}

// AdvanceLAC moves LastAddConfirmed only through a contiguous confirmed prefix.
func AdvanceLAC(lac int64, completed map[uint64]struct{}) int64 {
	var next uint64
	if lac >= 0 {
		next = uint64(lac) + 1
	}
	current := lac
	for {
		if _, ok := completed[next]; !ok {
			return current
		}
		current = int64(next)
		if next == ^uint64(0) {
			return current
		}
		next++
	}
}

// CreateOpenLedger writes metadata, then createLedger on every ensemble member.
func CreateOpenLedger(metas LedgerMetaStore, bookies map[BookieID]Bookie, ledgerID uint64, quorum Quorum, ensemble []BookieID, masterKey []byte) (LedgerMeta, error) {
	fresh, err := NewOpenLedger(ledgerID, quorum, ensemble, masterKey)
	if err != nil {
		return LedgerMeta{}, err
	}
	stored, err := metas.Create(fresh)
	if err != nil {
		if KindOf(err) != KindAlreadyExists {
			return LedgerMeta{}, err
		}
		existing, getErr := metas.Get(ledgerID)
		if getErr != nil {
			return LedgerMeta{}, getErr
		}
		if !sameParams(existing, fresh) {
			return LedgerMeta{}, errKind(KindMetaConflict, ledgerID, 0, fmt.Sprintf("ledger %d already exists with different parameters", ledgerID))
		}
		stored = existing
	}
	if err := CreateLedgerOnEnsemble(bookies, stored.Fragments[0].Ensemble, ledgerID, stored.MasterKey); err != nil {
		return LedgerMeta{}, err
	}
	return stored, nil
}

type labeledResult[T any] struct {
	id  BookieID
	val T
}

// parallelOn contacts each present target in parallel and waits for all replies.
func parallelOn[T any](bookies map[BookieID]Bookie, targets []BookieID, op func(Bookie) T) []T {
	labeled := parallelLabeled(bookies, targets, op)
	out := make([]T, len(labeled))
	for i, r := range labeled {
		out[i] = r.val
	}
	return out
}

func parallelLabeled[T any](bookies map[BookieID]Bookie, targets []BookieID, op func(Bookie) T) []labeledResult[T] {
	type item struct {
		id  BookieID
		val T
	}
	ch := make(chan item, len(targets))
	launched := 0
	for _, id := range targets {
		bookie, ok := bookies[id]
		if !ok {
			continue
		}
		launched++
		go func(id BookieID, b Bookie) {
			ch <- item{id: id, val: op(b)}
		}(id, bookie)
	}
	out := make([]labeledResult[T], 0, launched)
	for i := 0; i < launched; i++ {
		it := <-ch
		out = append(out, labeledResult[T]{id: it.id, val: it.val})
	}
	return out
}

type raceDecision bool

const (
	raceContinue raceDecision = false
	raceDone     raceDecision = true
)

// parallelRace contacts targets in parallel; decide runs after each reply.
// On raceDone, stop deciding further replies, but still wait for stragglers to
// finish. Used by fence / recovery paths that want a quiescent set. Hot append
// uses raceWriteAcks (Qa early return) instead.
func parallelRace[T any, R any](
	bookies map[BookieID]Bookie,
	targets []BookieID,
	op func(Bookie) T,
	decide func(BookieID, T, *R) raceDecision,
	state R,
) R {
	type item struct {
		id  BookieID
		val T
	}
	ch := make(chan item, len(targets))
	var wg sync.WaitGroup
	launched := 0
	for _, id := range targets {
		bookie, ok := bookies[id]
		if !ok {
			continue
		}
		launched++
		wg.Add(1)
		go func(id BookieID, b Bookie) {
			defer wg.Done()
			ch <- item{id: id, val: op(b)}
		}(id, bookie)
	}
	decided := false
	for i := 0; i < launched; i++ {
		it := <-ch
		if !decided && decide(it.id, it.val, &state) == raceDone {
			decided = true
			break
		}
	}
	wg.Wait()
	return state
}

// raceWriteAcks concludes at Qa (or a hard error); Qw stragglers drain in the background.
//
// Steps:
//  1. Acquire one qwTailGate slot (blocks when too many fanouts still have open Qw RPCs).
//  2. Spawn one goroutine per write-set bookie; each runs op and sends the result.
//  3. Collect replies until Qa acks or a hard error (Conflict / Unauthorized).
//  4. On Qa success or hard error, return immediately — do not wait for slow Qw tails.
//  5. The last finishing goroutine releases the gate slot.
//
// Soft errors and Fenced keep collecting; if every reply arrives without Qa, map to
// Fenced / NotEnoughBookies. Recovery repair uses parallelRace (join) instead.
func raceWriteAcks(bookies map[BookieID]Bookie, targets []BookieID, ledgerID uint64, qa int, op func(Bookie) error) (int, error) {
	type present struct {
		id BookieID
		b  Bookie
	}
	var list []present
	for _, id := range targets {
		b, ok := bookies[id]
		if !ok {
			continue
		}
		list = append(list, present{id: id, b: b})
	}
	launched := len(list)
	if launched == 0 {
		return 0, errKind(KindNotEnoughBookies, ledgerID, 0, "")
	}

	gate := getQwTailGate()
	gate.acquire()
	var outstanding atomic.Int64
	outstanding.Store(int64(launched))
	releaseOnce := func() {
		if outstanding.Add(-1) == 0 {
			gate.release()
		}
	}

	type item struct {
		err error
	}
	ch := make(chan item, launched)
	for _, p := range list {
		go func(b Bookie) {
			ch <- item{err: op(b)}
			releaseOnce()
		}(p.b)
	}

	acks := 0
	sawFence := false
	heard := 0
	for heard < launched {
		it := <-ch
		heard++
		if it.err == nil {
			acks++
			if acks >= qa {
				return acks, nil
			}
			continue
		}
		switch KindOf(it.err) {
		case KindFenced:
			sawFence = true
		case KindConflict, KindUnauthorized:
			return 0, it.err
		}
	}
	if acks >= qa {
		return acks, nil
	}
	if sawFence {
		return 0, errKind(KindFenced, ledgerID, 0, "")
	}
	return 0, errKind(KindNotEnoughBookies, ledgerID, 0, "")
}

// CreateLedgerOnEnsemble calls createLedger on each bookie in ensemble in parallel.
func CreateLedgerOnEnsemble(bookies map[BookieID]Bookie, ensemble []BookieID, ledgerID uint64, masterKey []byte) error {
	for _, id := range ensemble {
		if _, ok := bookies[id]; !ok {
			return errKind(KindNotEnoughBookies, ledgerID, 0, "")
		}
	}
	results := parallelOn(bookies, ensemble, func(b Bookie) error {
		return b.CreateLedger(ledgerID, masterKey)
	})
	for _, err := range results {
		if err != nil {
			return err
		}
	}
	return nil
}

// AppendEntry writes one entry to its write quorum. The result is the number of journal acks (>= Qa).
//
// Fans out AddEntry and returns as soon as Qa journal acks arrive (or a hard error).
// Remaining Qw RPCs keep running; OPENLEDGER_QW_TAIL caps how many such fanouts can be
// in flight so early return does not flood bookies.
func AppendEntry(bookies map[BookieID]Bookie, meta LedgerMeta, entryID uint64, lac int64, payload []byte) (int, error) {
	if meta.State != StateOpen {
		return 0, invalid("append requires ledger metadata OPEN")
	}
	frag, err := FragmentFor(meta, entryID)
	if err != nil {
		return 0, err
	}
	targets, err := WriteSet(frag.Ensemble, meta.Quorum.Qw, entryID)
	if err != nil {
		return 0, err
	}
	payload = append([]byte(nil), payload...)
	key := append([]byte(nil), meta.MasterKey...)
	return raceWriteAcks(bookies, targets, meta.LedgerID, int(meta.Quorum.Qa), func(b Bookie) error {
		return b.AddEntry(meta.LedgerID, entryID, lac, payload, key)
	})
}

// ReadEntry reads one entry from its write set. One matching copy is enough.
func ReadEntry(bookies map[BookieID]Bookie, meta LedgerMeta, entryID uint64) (Entry, error) {
	entry, ok, err := probeEntry(bookies, meta, entryID, false)
	if err != nil {
		return Entry{}, err
	}
	if !ok {
		return Entry{}, errKind(KindNoSuchEntry, meta.LedgerID, entryID, "")
	}
	return entry, nil
}

// ChangeEnsemble appends a fragment while metadata is OPEN.
// It does not create the ledger on the new bookies.
func ChangeEnsemble(metas LedgerMetaStore, ledgerID, firstEntryID uint64, ensemble []BookieID) (LedgerMeta, error) {
	for attempt := 0; attempt < casAttempts; attempt++ {
		meta, err := metas.Get(ledgerID)
		if err != nil {
			return LedgerMeta{}, err
		}
		if meta.State != StateOpen {
			return LedgerMeta{}, invalid("ensemble change requires ledger metadata OPEN")
		}
		if err := validateEnsemble(ensemble, meta.Quorum); err != nil {
			return LedgerMeta{}, err
		}
		if len(meta.Fragments) == 0 {
			return LedgerMeta{}, invalid("ledger has no fragments")
		}
		last := meta.Fragments[len(meta.Fragments)-1]
		if firstEntryID <= last.FirstEntryID {
			return LedgerMeta{}, invalid("new fragment must start after the current fragment")
		}
		next := meta.clone()
		next.Fragments = append(next.Fragments, Fragment{
			FirstEntryID: firstEntryID,
			Ensemble:     append([]BookieID(nil), ensemble...),
		})
		stored, err := metas.CompareAndSwap(meta.MetaVersion, next)
		if err == nil {
			return stored, nil
		}
		if KindOf(err) != KindVersionConflict {
			return LedgerMeta{}, err
		}
	}
	return LedgerMeta{}, errKind(KindMetaConflict, ledgerID, 0, fmt.Sprintf("ensemble change on %d did not converge", ledgerID))
}

// CloseLedger CAS-es metadata to CLOSED. It does not fence bookies.
func CloseLedger(metas LedgerMetaStore, ledgerID uint64, lastEntryID int64) (int64, error) {
	if lastEntryID < -1 {
		return 0, invalid("last_entry_id must be >= -1")
	}
	for attempt := 0; attempt < casAttempts; attempt++ {
		meta, err := metas.Get(ledgerID)
		if err != nil {
			return 0, err
		}
		switch meta.State {
		case StateClosed:
			if meta.LastEntryID == lastEntryID {
				return lastEntryID, nil
			}
			return 0, errKind(KindMetaConflict, ledgerID, 0, fmt.Sprintf("ledger %d closed at %d not %d", ledgerID, meta.LastEntryID, lastEntryID))
		case StateInRecovery:
			return 0, invalid("ledger is in recovery; finish RecoverLedger")
		case StateOpen:
			next := meta.clone()
			next.State = StateClosed
			next.LastEntryID = lastEntryID
			if _, err := metas.CompareAndSwap(meta.MetaVersion, next); err != nil {
				if KindOf(err) == KindVersionConflict {
					continue
				}
				return 0, err
			}
			return lastEntryID, nil
		}
	}
	return 0, errKind(KindMetaConflict, ledgerID, 0, fmt.Sprintf("close of %d did not converge", ledgerID))
}

// RecoverLedger fences until coverage, reads forward from the max LAC, repairs, then CAS-es CLOSED.
func RecoverLedger(metas LedgerMetaStore, bookies map[BookieID]Bookie, ledgerID uint64) (int64, error) {
	for attempt := 0; attempt < casAttempts; attempt++ {
		last, done, err := recoverOnce(metas, bookies, ledgerID)
		if err != nil {
			return 0, err
		}
		if done {
			return last, nil
		}
	}
	return 0, errKind(KindMetaConflict, ledgerID, 0, fmt.Sprintf("recover of %d did not converge", ledgerID))
}

func recoverOnce(metas LedgerMetaStore, bookies map[BookieID]Bookie, ledgerID uint64) (int64, bool, error) {
	meta, err := metas.Get(ledgerID)
	if err != nil {
		return 0, false, err
	}
	if meta.State == StateClosed {
		return meta.LastEntryID, true, nil
	}
	if meta.State == StateOpen {
		next := meta.clone()
		next.State = StateInRecovery
		if _, err := metas.CompareAndSwap(meta.MetaVersion, next); err != nil {
			if KindOf(err) == KindVersionConflict {
				return 0, false, nil
			}
			return 0, false, err
		}
	}

	meta, err = metas.Get(ledgerID)
	if err != nil {
		return 0, false, err
	}
	if meta.State == StateClosed {
		return meta.LastEntryID, true, nil
	}
	if err := fenceToCoverage(bookies, meta); err != nil {
		return 0, false, err
	}
	maxLAC, err := maxLAC(bookies, meta)
	if err != nil {
		return 0, false, err
	}
	last, err := scanTail(bookies, meta, maxLAC)
	if err != nil {
		return 0, false, err
	}

	meta, err = metas.Get(ledgerID)
	if err != nil {
		return 0, false, err
	}
	if meta.State == StateClosed {
		return meta.LastEntryID, true, nil
	}
	if meta.State != StateInRecovery {
		return 0, false, nil
	}
	next := meta.clone()
	next.State = StateClosed
	next.LastEntryID = last
	if _, err := metas.CompareAndSwap(meta.MetaVersion, next); err != nil {
		if KindOf(err) != KindVersionConflict {
			return 0, false, err
		}
		current, getErr := metas.Get(ledgerID)
		if getErr != nil {
			return 0, false, getErr
		}
		if current.State == StateClosed {
			return current.LastEntryID, true, nil
		}
		return 0, false, nil
	}
	return last, true, nil
}

// fenceToCoverage fences ensemble members until every fragment has write-quorum coverage.
// Returns as soon as coverage is known (straggler fences still complete in the background).
func fenceToCoverage(bookies map[BookieID]Bookie, meta LedgerMeta) error {
	seen := map[BookieID]struct{}{}
	var targets []BookieID
	for _, frag := range meta.Fragments {
		for _, id := range frag.Ensemble {
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			targets = append(targets, id)
		}
	}
	key := append([]byte(nil), meta.MasterKey...)
	type acc struct {
		fenced map[BookieID]struct{}
		done   error
		ok     bool
	}
	a := parallelRace(bookies, targets, func(b Bookie) error {
		return b.FenceLedger(meta.LedgerID, key)
	}, func(id BookieID, err error, a *acc) raceDecision {
		if err == nil {
			a.fenced[id] = struct{}{}
		} else if KindOf(err) == KindUnauthorized {
			a.done = errKind(KindUnauthorized, meta.LedgerID, 0, "")
			return raceDone
		}
		covered := true
		for _, frag := range meta.Fragments {
			if !WriteQuorumCovered(frag.Ensemble, meta.Quorum, a.fenced) {
				covered = false
				break
			}
		}
		if covered {
			a.ok = true
			return raceDone
		}
		return raceContinue
	}, acc{fenced: map[BookieID]struct{}{}})
	if a.done != nil {
		return a.done
	}
	if a.ok {
		return nil
	}
	return errKind(KindNotEnoughBookies, meta.LedgerID, 0, "")
}

func maxLAC(bookies map[BookieID]Bookie, meta LedgerMeta) (int64, error) {
	if len(meta.Fragments) == 0 {
		return 0, invalid("ledger has no fragments")
	}
	ensemble := meta.Fragments[len(meta.Fragments)-1].Ensemble
	type lacResult struct {
		lac int64
		err error
	}
	results := parallelOn(bookies, ensemble, func(b Bookie) lacResult {
		lac, err := b.ReadLastConfirmed(meta.LedgerID)
		return lacResult{lac: lac, err: err}
	})
	heard := 0
	max := int64(-1)
	for _, r := range results {
		if r.err == nil {
			heard++
			if r.lac > max {
				max = r.lac
			}
			continue
		}
		if KindOf(r.err) == KindNotFound {
			heard++
		}
	}
	if heard < int(meta.Quorum.Qa) {
		return 0, errKind(KindNotEnoughBookies, meta.LedgerID, 0, "")
	}
	if max < -1 {
		max = -1
	}
	return max, nil
}

func entryAfterLAC(maxLAC int64) (uint64, error) {
	if maxLAC < 0 {
		return 0, nil
	}
	if maxLAC > int64(^uint64(0)>>1) {
		return 0, invalid("lac does not fit in entry id")
	}
	return uint64(maxLAC) + 1, nil
}

func requireEntryIDI64(entryID uint64) error {
	if entryID > uint64(^uint64(0)>>1) {
		return invalid("entry id exceeds i64")
	}
	return nil
}

func nextEntryID(entryID uint64) (uint64, error) {
	if entryID == ^uint64(0) {
		return 0, invalid("entry id overflow")
	}
	return entryID + 1, nil
}

func ensembleEqual(a, b []BookieID) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// scanTail forward-scans past maxLAC, repairing each found entry until the first hole.
// Prefers fenced ReadEntries batches merged across the fragment ensemble; falls back
// to a single-entry probe when the batch does not cover the next id.
func scanTail(bookies map[BookieID]Bookie, meta LedgerMeta, maxLAC int64) (int64, error) {
	last := maxLAC
	entryID, err := entryAfterLAC(maxLAC)
	if err != nil {
		return 0, err
	}
	for {
		if err := requireEntryIDI64(entryID); err != nil {
			return 0, err
		}
		frag, err := FragmentFor(meta, entryID)
		if err != nil {
			return 0, err
		}
		batchEnsemble := append([]BookieID(nil), frag.Ensemble...)
		found, err := fetchTailBatch(bookies, meta, batchEnsemble, entryID, recoverReadBatch)
		if err != nil {
			return 0, err
		}
		for {
			if err := requireEntryIDI64(entryID); err != nil {
				return 0, err
			}
			cur, err := FragmentFor(meta, entryID)
			if err != nil {
				return 0, err
			}
			if !ensembleEqual(cur.Ensemble, batchEnsemble) {
				break
			}
			if entry, ok := found[entryID]; ok {
				if err := repair(bookies, meta, entry); err != nil {
					return 0, err
				}
				last = int64(entryID)
				entryID, err = nextEntryID(entryID)
				if err != nil {
					return 0, err
				}
				continue
			}
			// RecoveryReadsFence (BK #2614): probe fences write-set members before read.
			entry, ok, err := probeEntry(bookies, meta, entryID, true)
			if err != nil {
				return 0, err
			}
			if !ok {
				return last, nil
			}
			if err := repair(bookies, meta, entry); err != nil {
				return 0, err
			}
			last = int64(entryID)
			entryID, err = nextEntryID(entryID)
			if err != nil {
				return 0, err
			}
			break
		}
	}
}

type batchResult struct {
	entries []Entry
	err     error
}

// fetchTailBatch fences ensemble then merges ReadEntries starting at from.
func fetchTailBatch(bookies map[BookieID]Bookie, meta LedgerMeta, ensemble []BookieID, from uint64, max int) (map[uint64]Entry, error) {
	key := append([]byte(nil), meta.MasterKey...)
	results := parallelOn(bookies, ensemble, func(b Bookie) batchResult {
		if err := b.FenceLedger(meta.LedgerID, key); err != nil {
			return batchResult{err: err}
		}
		entries, err := b.ReadEntries(meta.LedgerID, from, max)
		return batchResult{entries: entries, err: err}
	})
	found := map[uint64]Entry{}
	for _, r := range results {
		if r.err != nil {
			switch KindOf(r.err) {
			case KindNotFound:
				continue
			case KindUnauthorized:
				return nil, errKind(KindUnauthorized, meta.LedgerID, 0, "")
			default:
				continue
			}
		}
		for _, entry := range r.entries {
			if prev, ok := found[entry.EntryID]; ok {
				if !bytes.Equal(prev.Payload, entry.Payload) {
					return nil, errKind(KindConflict, meta.LedgerID, entry.EntryID, "")
				}
				continue
			}
			found[entry.EntryID] = entry
		}
	}
	return found, nil
}

// probeEntry returns (entry, true) when a copy is found.
// When fence is true, fence each contacted bookie before reading so a negative
// answer cannot later flip to a successful add (BK #2614 / RecoveryReadsFence).
func probeEntry(bookies map[BookieID]Bookie, meta LedgerMeta, entryID uint64, fence bool) (Entry, bool, error) {
	frag, err := FragmentFor(meta, entryID)
	if err != nil {
		return Entry{}, false, err
	}
	targets, err := WriteSet(frag.Ensemble, meta.Quorum.Qw, entryID)
	if err != nil {
		return Entry{}, false, err
	}
	anyDown := false
	for _, id := range targets {
		if _, ok := bookies[id]; !ok {
			anyDown = true
			break
		}
	}
	key := append([]byte(nil), meta.MasterKey...)
	type readResult struct {
		entry Entry
		err   error
	}
	results := parallelOn(bookies, targets, func(b Bookie) readResult {
		if fence {
			if err := b.FenceLedger(meta.LedgerID, key); err != nil {
				return readResult{err: err}
			}
		}
		entry, err := b.ReadEntry(meta.LedgerID, entryID)
		return readResult{entry: entry, err: err}
	})
	var found Entry
	have := false
	anyAbsence := false
	for _, r := range results {
		if r.err == nil {
			if have {
				if !bytes.Equal(found.Payload, r.entry.Payload) {
					return Entry{}, false, errKind(KindConflict, meta.LedgerID, entryID, "")
				}
			} else {
				found = r.entry
				have = true
			}
			continue
		}
		switch KindOf(r.err) {
		case KindNoSuchEntry, KindNotFound:
			anyAbsence = true
		case KindUnauthorized:
			if fence {
				return Entry{}, false, errKind(KindUnauthorized, meta.LedgerID, 0, "")
			}
			anyDown = true
		default:
			anyDown = true
		}
	}
	if have {
		return found, true, nil
	}
	if anyDown || !anyAbsence {
		return Entry{}, false, errKind(KindNotEnoughBookies, meta.LedgerID, 0, "")
	}
	return Entry{}, false, nil
}

func repair(bookies map[BookieID]Bookie, meta LedgerMeta, entry Entry) error {
	frag, err := FragmentFor(meta, entry.EntryID)
	if err != nil {
		return err
	}
	targets, err := WriteSet(frag.Ensemble, meta.Quorum.Qw, entry.EntryID)
	if err != nil {
		return err
	}
	payload := append([]byte(nil), entry.Payload...)
	key := append([]byte(nil), meta.MasterKey...)
	qa := int(meta.Quorum.Qa)
	type acc struct {
		acks     int
		sawFence bool
		hardErr  error
	}
	// Join all recovery workers (correctness over Qa early return).
	a := parallelRace(bookies, targets, func(b Bookie) error {
		return b.RecoveryAddEntry(meta.LedgerID, entry.EntryID, entry.LAC, payload, key)
	}, func(_ BookieID, err error, a *acc) raceDecision {
		if err == nil {
			a.acks++
			if a.acks >= qa {
				return raceDone
			}
			return raceContinue
		}
		switch KindOf(err) {
		case KindFenced:
			a.sawFence = true
			return raceContinue
		case KindConflict, KindUnauthorized:
			a.hardErr = err
			return raceDone
		default:
			return raceContinue
		}
	}, acc{})
	if a.hardErr != nil {
		return a.hardErr
	}
	if a.acks >= qa {
		return nil
	}
	if a.sawFence {
		return errKind(KindFenced, meta.LedgerID, 0, "")
	}
	return errKind(KindNotEnoughBookies, meta.LedgerID, 0, "")
}

// Writer is a single writer. Each append waits for Qa before the next entry id is issued.
type Writer struct {
	metas   LedgerMetaStore
	bookies map[BookieID]Bookie
	meta    LedgerMeta
	next    uint64
	lac     int64
}

// Create opens a ledger and returns a writer positioned at entry 0.
func Create(metas LedgerMetaStore, bookies map[BookieID]Bookie, ledgerID uint64, quorum Quorum, ensemble []BookieID, masterKey []byte) (*Writer, error) {
	meta, err := CreateOpenLedger(metas, bookies, ledgerID, quorum, ensemble, masterKey)
	if err != nil {
		return nil, err
	}
	return &Writer{metas: metas, bookies: bookies, meta: meta, next: 0, lac: -1}, nil
}

// Meta returns the metadata this writer last observed.
func (w *Writer) Meta() LedgerMeta { return w.meta.clone() }

// LAC is the LastAddConfirmed this writer has released.
func (w *Writer) LAC() int64 { return w.lac }

// NextEntryID is the next entry id that will be assigned.
func (w *Writer) NextEntryID() uint64 { return w.next }

// Append writes one payload. The entry piggybacks the previous LAC.
func (w *Writer) Append(payload []byte) (uint64, error) {
	entryID := w.next
	if _, err := AppendEntry(w.bookies, w.meta, entryID, w.lac, payload); err != nil {
		return 0, err
	}
	if entryID == ^uint64(0) {
		return 0, invalid("entry id overflow")
	}
	w.next = entryID + 1
	w.lac = int64(entryID)
	return entryID, nil
}

// Read reads one entry through the current ensemble.
func (w *Writer) Read(entryID uint64) (Entry, error) {
	return ReadEntry(w.bookies, w.meta, entryID)
}

// ChangeEnsemble switches the ensemble at firstEntryID and creates the ledger on the new bookies.
// firstEntryID must equal NextEntryID so no issued entry is retargeted (BK #4924).
func (w *Writer) ChangeEnsemble(firstEntryID uint64, ensemble []BookieID) error {
	if firstEntryID != w.next {
		return invalid(fmt.Sprintf(
			"ensemble change firstEntryID %d must equal next %d (no pending/issued gap)",
			firstEntryID, w.next,
		))
	}
	meta, err := ChangeEnsemble(w.metas, w.meta.LedgerID, firstEntryID, ensemble)
	if err != nil {
		return err
	}
	newest := meta.Fragments[len(meta.Fragments)-1]
	if err := CreateLedgerOnEnsemble(w.bookies, newest.Ensemble, w.meta.LedgerID, w.meta.MasterKey); err != nil {
		return err
	}
	w.meta = meta
	return nil
}

// Close seals metadata at the writer's LAC.
func (w *Writer) Close() (int64, error) {
	return CloseLedger(w.metas, w.meta.LedgerID, w.lac)
}

// PipelineWriter tracks in-flight pipelined adds so ensemble changes cannot
// retarget entries already sent to the old write set (BK #4194 / #4924).
//
// Submit starts the write-set append in the background; Confirm joins Qa then
// advances LAC contiguously.
type PipelineWriter struct {
	metas     LedgerMetaStore
	bookies   map[BookieID]Bookie
	meta      LedgerMeta
	next      uint64
	lac       int64
	pending   map[uint64]struct{}
	completed map[uint64]struct{}
	inflight  map[uint64]<-chan error
}

// CreatePipeline opens a ledger and returns a pipeline writer at entry 0.
func CreatePipeline(metas LedgerMetaStore, bookies map[BookieID]Bookie, ledgerID uint64, quorum Quorum, ensemble []BookieID, masterKey []byte) (*PipelineWriter, error) {
	meta, err := CreateOpenLedger(metas, bookies, ledgerID, quorum, ensemble, masterKey)
	if err != nil {
		return nil, err
	}
	return &PipelineWriter{
		metas:     metas,
		bookies:   bookies,
		meta:      meta,
		next:      0,
		lac:       -1,
		pending:   map[uint64]struct{}{},
		completed: map[uint64]struct{}{},
		inflight:  map[uint64]<-chan error{},
	}, nil
}

// PendingCount is the number of submitted but unconfirmed entries.
func (w *PipelineWriter) PendingCount() int { return len(w.pending) }

// LAC is the contiguous confirmed prefix.
func (w *PipelineWriter) LAC() int64 { return w.lac }

// NextEntryID is the next id that Submit will assign.
func (w *PipelineWriter) NextEntryID() uint64 { return w.next }

// Submit assigns an id, marks it pending, and starts the write-set append in the background.
func (w *PipelineWriter) Submit(payload []byte) (uint64, error) {
	if w.meta.State != StateOpen {
		return 0, invalid("append requires ledger metadata OPEN")
	}
	entryID := w.next
	if entryID == ^uint64(0) {
		return 0, invalid("entry id overflow")
	}
	w.pending[entryID] = struct{}{}
	w.next = entryID + 1

	payload = append([]byte(nil), payload...)
	bookies := w.bookies
	meta := w.meta
	lac := w.lac
	ch := make(chan error, 1)
	w.inflight[entryID] = ch
	go func() {
		_, err := AppendEntry(bookies, meta, entryID, lac, payload)
		ch <- err
	}()
	return entryID, nil
}

// Confirm waits for a submitted entry's Qa, then advances LAC contiguously.
func (w *PipelineWriter) Confirm(entryID uint64) (int64, error) {
	if _, ok := w.pending[entryID]; !ok {
		return 0, invalid(fmt.Sprintf("entry %d is not pending", entryID))
	}
	ch, ok := w.inflight[entryID]
	if !ok {
		return 0, invalid(fmt.Sprintf("entry %d has no in-flight append", entryID))
	}
	err := <-ch
	delete(w.inflight, entryID)
	if err != nil {
		delete(w.pending, entryID)
		return 0, err
	}
	delete(w.pending, entryID)
	w.completed[entryID] = struct{}{}
	w.lac = AdvanceLAC(w.lac, w.completed)
	for id := range w.completed {
		if int64(id) <= w.lac {
			delete(w.completed, id)
		}
	}
	return w.lac, nil
}

// Abandon drops a pending entry after a failed or cancelled pipeline attempt.
// It joins the background add so it cannot outlive the writer; the Qa outcome is ignored.
func (w *PipelineWriter) Abandon(entryID uint64) error {
	if _, ok := w.pending[entryID]; !ok {
		return invalid(fmt.Sprintf("entry %d is not pending", entryID))
	}
	delete(w.pending, entryID)
	if ch, ok := w.inflight[entryID]; ok {
		<-ch
		delete(w.inflight, entryID)
	}
	return nil
}

// Append is submit+confirm.
func (w *PipelineWriter) Append(payload []byte) (uint64, error) {
	id, err := w.Submit(payload)
	if err != nil {
		return 0, err
	}
	if _, err := w.Confirm(id); err != nil {
		return 0, err
	}
	return id, nil
}

// ChangeEnsemble starts a new fragment at NextEntryID. Pending must be empty.
func (w *PipelineWriter) ChangeEnsemble(ensemble []BookieID) error {
	if len(w.pending) > 0 {
		return invalid(fmt.Sprintf(
			"ensemble change blocked by %d pending add(s); drain or abandon first",
			len(w.pending),
		))
	}
	meta, err := ChangeEnsemble(w.metas, w.meta.LedgerID, w.next, ensemble)
	if err != nil {
		return err
	}
	newest := meta.Fragments[len(meta.Fragments)-1]
	if err := CreateLedgerOnEnsemble(w.bookies, newest.Ensemble, w.meta.LedgerID, w.meta.MasterKey); err != nil {
		return err
	}
	w.meta = meta
	return nil
}

// Close seals metadata at this writer's LAC. Pending adds must be empty.
func (w *PipelineWriter) Close() (int64, error) {
	if len(w.pending) > 0 {
		return 0, invalid("close blocked by pending adds")
	}
	last, err := CloseLedger(w.metas, w.meta.LedgerID, w.lac)
	if err != nil {
		return 0, err
	}
	meta, err := w.metas.Get(w.meta.LedgerID)
	if err != nil {
		return 0, err
	}
	w.meta = meta
	return last, nil
}
