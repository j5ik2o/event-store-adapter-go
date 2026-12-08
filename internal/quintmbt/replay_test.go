//go:build quint_mbt

package quintmbt

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"

	eventstore "github.com/j5ik2o/event-store-adapter-go/v5"
)

type mbtEvent struct {
	SeqNr int `json:"seq_nr"`
}

type mbtAggregate struct {
	Bits seqBits `json:"bits"`
}

type writerSession struct {
	aid              int
	observedHeadSeq  int
	observedHasSnap  bool
	observedSnapSeq  int
	observedSnapBits seqBits
	loadedSeqNr      int
	loadedBits       seqBits
	hadConflict      bool
}

type replayStats struct {
	traces               int
	steps                int
	conflicts            int
	retryReads           int
	retrySuccesses       int
	gapRejects           int
	zeroSeqRejects       int
	mismatchedSnapReject int
	eventOnlyCommits     int
	eventAndSnapCommits  int
}

var fixedOccurredAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func mbtAggregateID(a int) (eventstore.AggregateID, error) {
	return eventstore.NewAggregateID("agg", strconv.Itoa(a))
}

func replayTrace(
	ctx context.Context,
	es eventstore.EventStore[mbtEvent, mbtAggregate],
	mainMod string,
	maxSeq int,
	tracePath string,
	stats *replayStats,
) error {
	raw, err := os.ReadFile(tracePath)
	if err != nil {
		return err
	}
	var tr itfTrace
	if err := json.Unmarshal(raw, &tr); err != nil {
		return err
	}
	if len(tr.States) == 0 {
		return fmt.Errorf("empty trace %s", tracePath)
	}
	if _, err := parseActionTaken(tr.States[0]["mbt::actionTaken"], true); err != nil {
		return fmt.Errorf("state 0: %w", err)
	}

	prefix := mainMod + "::occ::"
	sessions := map[int]*writerSession{}
	stats.traces++

	for idx := 1; idx < len(tr.States); idx++ {
		if err := replayStep(ctx, es, prefix, maxSeq, tr.States[idx-1], tr.States[idx], idx, sessions, stats); err != nil {
			return err
		}
	}
	return nil
}

func replayStep(
	ctx context.Context,
	es eventstore.EventStore[mbtEvent, mbtAggregate],
	prefix string,
	maxSeq int,
	prevState, st map[string]json.RawMessage,
	idx int,
	sessions map[int]*writerSession,
	stats *replayStats,
) error {
	action, err := parseActionTaken(st["mbt::actionTaken"], false)
	if err != nil {
		return fmt.Errorf("step %d: %w", idx, err)
	}
	w, hasW, err := parseOptIntPick(st["mbt::nondetPicks"], "w")
	if err != nil || !hasW {
		return fmt.Errorf("step %d pick w: hasW=%v err=%w", idx, hasW, err)
	}
	aPick, _, err := parseOptIntPick(st["mbt::nondetPicks"], "a")
	if err != nil {
		return fmt.Errorf("step %d pick a: %w", idx, err)
	}
	writers, err := parseWritersMap(st[prefix+"writers"])
	if err != nil {
		return fmt.Errorf("step %d writers: %w", idx, err)
	}
	mw, ok := writers[w]
	if !ok {
		return fmt.Errorf("step %d: writer %d absent from model state", idx, w)
	}
	ws := sessions[w]
	if ws == nil {
		ws = &writerSession{}
		sessions[w] = ws
	}
	stats.steps++

	if err := executeAction(ctx, es, action, w, aPick, prefix, prevState, mw, ws, stats); err != nil {
		return fmt.Errorf("step %d %s: %w", idx, action, err)
	}
	return verifyStoreState(ctx, es, prefix, maxSeq, st, idx)
}

func executeAction(
	ctx context.Context,
	es eventstore.EventStore[mbtEvent, mbtAggregate],
	action string,
	w, aPick int,
	prefix string,
	prevState map[string]json.RawMessage,
	mw modelWriter,
	ws *writerSession,
	stats *replayStats,
) error {
	switch action {
	case "readLatestSnapshot", "retryReadLatestSnapshot":
		targetA := aPick
		if action == "retryReadLatestSnapshot" {
			targetA = ws.aid
			stats.retryReads++
		}
		aid, err := mbtAggregateID(targetA)
		if err != nil {
			return err
		}
		sr, err := es.GetLatestSnapshotByID(ctx, aid)
		if err != nil {
			return fmt.Errorf("unexpected err: %w", err)
		}
		ws.aid = targetA
		if sr == nil {
			ws.observedHeadSeq, ws.observedHasSnap, ws.observedSnapSeq, ws.observedSnapBits = 0, false, 0, seqBits{}
		} else {
			ws.observedHeadSeq = int(sr.HeadSeqNr)
			if sr.Snapshot != nil {
				ws.observedHasSnap = true
				ws.observedSnapSeq = int(sr.Snapshot.SeqNr())
				ws.observedSnapBits = sr.Snapshot.Aggregate().Bits
			} else {
				ws.observedHasSnap, ws.observedSnapSeq, ws.observedSnapBits = false, 0, seqBits{}
			}
		}
		if ws.observedHeadSeq != mw.ObservedHeadSeq || ws.observedHasSnap != mw.ObservedHasSnap ||
			ws.observedSnapSeq != mw.ObservedSnapSeq || ws.observedSnapBits != mw.ObservedSnapBits {
			return fmt.Errorf("writer %d observed mismatch: got (head=%d hasSnap=%v snapSeq=%d bits=%+v) want (head=%d hasSnap=%v snapSeq=%d bits=%+v)",
				w, ws.observedHeadSeq, ws.observedHasSnap, ws.observedSnapSeq, ws.observedSnapBits,
				mw.ObservedHeadSeq, mw.ObservedHasSnap, mw.ObservedSnapSeq, mw.ObservedSnapBits)
		}

	case "readEventsSince":
		aid, err := mbtAggregateID(ws.aid)
		if err != nil {
			return err
		}
		startSeq, baseSeq, baseBits := 1, 0, seqBits{}
		if ws.observedHeadSeq > 0 && ws.observedHasSnap {
			startSeq = ws.observedSnapSeq + 1
			baseSeq = ws.observedSnapSeq
			baseBits = ws.observedSnapBits
		}
		evs, err := es.GetEventsByIDSinceSeqNr(ctx, aid, eventstore.SeqNr(startSeq))
		if err != nil {
			return fmt.Errorf("unexpected err: %w", err)
		}
		var fetched seqBits
		for _, ev := range evs {
			fetched = addBit(fetched, int(ev.SeqNr()))
		}
		if overlapsBits(baseBits, fetched) {
			return fmt.Errorf("writer %d duplicate replay overlap: base=%+v fetched=%+v", w, baseBits, fetched)
		}
		bits := baseBits
		for _, ev := range evs {
			bits = addBit(bits, int(ev.SeqNr()))
		}
		ws.loadedBits = bits
		ws.loadedSeqNr = maxBit(bits, baseSeq)
		if ws.loadedSeqNr != mw.LoadedSeqNr || ws.loadedBits != mw.LoadedBits {
			return fmt.Errorf("writer %d loaded mismatch: got (seq=%d bits=%+v) want (seq=%d bits=%+v)",
				w, ws.loadedSeqNr, ws.loadedBits, mw.LoadedSeqNr, mw.LoadedBits)
		}

	case "persistEvent":
		return executePersist(ctx, es, ws, mw, false, stats)

	case "persistEventAndSnapshot":
		return executePersist(ctx, es, ws, mw, true, stats)

	case "finishReadOnly":
		*ws = writerSession{}

	case "attemptGapWrite":
		prevHead, err := parseIntMap(prevState[prefix+"headSeq"])
		if err != nil {
			return err
		}
		aid, err := mbtAggregateID(aPick)
		if err != nil {
			return err
		}
		gapSeq := prevHead[aPick] + 2
		ev, err := eventstore.NewEventEnvelope(aid, eventstore.SeqNr(gapSeq), fixedOccurredAt, mbtEvent{SeqNr: gapSeq})
		if err != nil {
			return fmt.Errorf("NewEventEnvelope: %w", err)
		}
		gotErr, mapErr := classifyWriteError(es.PersistEvent(ctx, ev))
		if mapErr != nil {
			return mapErr
		}
		if gotErr != mw.LastError {
			return fmt.Errorf("err mismatch got=%s want=%s", gotErr, mw.LastError)
		}
		stats.gapRejects++

	case "attemptZeroSeqWrite":
		aid, err := mbtAggregateID(aPick)
		if err != nil {
			return err
		}
		_, err = eventstore.NewEventEnvelope(aid, eventstore.SeqNr(0), fixedOccurredAt, mbtEvent{SeqNr: 0})
		gotErr, mapErr := classifyWriteError(err)
		if mapErr != nil {
			return mapErr
		}
		if gotErr != mw.LastError {
			return fmt.Errorf("err mismatch got=%s want=%s", gotErr, mw.LastError)
		}
		stats.zeroSeqRejects++

	case "attemptMismatchedSnapshotWrite":
		aid, err := mbtAggregateID(ws.aid)
		if err != nil {
			return err
		}
		nextSeq := ws.loadedSeqNr + 1
		ev, err := eventstore.NewEventEnvelope(aid, eventstore.SeqNr(nextSeq), fixedOccurredAt, mbtEvent{SeqNr: nextSeq})
		if err != nil {
			return fmt.Errorf("NewEventEnvelope: %w", err)
		}
		sn, err := eventstore.NewSnapshotEnvelope(mbtAggregate{Bits: addBit(ws.loadedBits, nextSeq)}, eventstore.SeqNr(nextSeq+1))
		if err != nil {
			return fmt.Errorf("NewSnapshotEnvelope: %w", err)
		}
		gotErr, mapErr := classifyWriteError(es.PersistEventAndSnapshot(ctx, ev, sn))
		if mapErr != nil {
			return mapErr
		}
		if gotErr != mw.LastError {
			return fmt.Errorf("err mismatch got=%s want=%s", gotErr, mw.LastError)
		}
		stats.mismatchedSnapReject++
	}
	return nil
}

func executePersist(
	ctx context.Context,
	es eventstore.EventStore[mbtEvent, mbtAggregate],
	ws *writerSession,
	mw modelWriter,
	withSnap bool,
	stats *replayStats,
) error {
	aid, err := mbtAggregateID(ws.aid)
	if err != nil {
		return err
	}
	nextSeq := ws.loadedSeqNr + 1
	ev, err := eventstore.NewEventEnvelope(aid, eventstore.SeqNr(nextSeq), fixedOccurredAt, mbtEvent{SeqNr: nextSeq})
	if err != nil {
		return fmt.Errorf("NewEventEnvelope: %w", err)
	}
	var writeErr error
	if withSnap {
		sn, snErr := eventstore.NewSnapshotEnvelope(mbtAggregate{Bits: addBit(ws.loadedBits, nextSeq)}, eventstore.SeqNr(nextSeq))
		if snErr != nil {
			return fmt.Errorf("NewSnapshotEnvelope: %w", snErr)
		}
		writeErr = es.PersistEventAndSnapshot(ctx, ev, sn)
	} else {
		writeErr = es.PersistEvent(ctx, ev)
	}
	gotErr, mapErr := classifyWriteError(writeErr)
	if mapErr != nil {
		return mapErr
	}
	if gotErr != mw.LastError {
		return fmt.Errorf("err mismatch got=%s want=%s", gotErr, mw.LastError)
	}
	if gotErr == "NoError" {
		if withSnap {
			stats.eventAndSnapCommits++
		} else {
			stats.eventOnlyCommits++
		}
		if ws.hadConflict {
			stats.retrySuccesses++
		}
		*ws = writerSession{}
	} else if gotErr == "OptimisticLock" {
		stats.conflicts++
		ws.hadConflict = true
	}
	return nil
}
