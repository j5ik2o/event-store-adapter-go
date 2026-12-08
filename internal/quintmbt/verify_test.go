//go:build quint_mbt

package quintmbt

import (
	"context"
	"encoding/json"
	"fmt"

	eventstore "github.com/j5ik2o/event-store-adapter-go/v5"
)

func verifyStoreState(
	ctx context.Context,
	es eventstore.EventStore[mbtEvent, mbtAggregate],
	prefix string,
	maxSeq int,
	st map[string]json.RawMessage,
	idx int,
) error {
	headSeq, err := parseIntMap(st[prefix+"headSeq"])
	if err != nil {
		return fmt.Errorf("step %d headSeq: %w", idx, err)
	}
	snapSeq, err := parseIntMap(st[prefix+"snapSeq"])
	if err != nil {
		return fmt.Errorf("step %d snapSeq: %w", idx, err)
	}
	snapBits, err := parseSeqBitsMap(st[prefix+"snapBits"])
	if err != nil {
		return fmt.Errorf("step %d snapBits: %w", idx, err)
	}
	journal, err := parseIntMap(st[prefix+"journal"])
	if err != nil {
		return fmt.Errorf("step %d journal: %w", idx, err)
	}

	for a, wantHead := range headSeq {
		aid, err := mbtAggregateID(a)
		if err != nil {
			return err
		}
		sr, err := es.GetLatestSnapshotByID(ctx, aid)
		if err != nil {
			return fmt.Errorf("step %d verify GetLatestSnapshotByID(%d): %w", idx, a, err)
		}
		gotHead, gotSnap, gotBits := 0, 0, seqBits{}
		if sr != nil {
			gotHead = int(sr.HeadSeqNr)
			if sr.Snapshot != nil {
				gotSnap = int(sr.Snapshot.SeqNr())
				gotBits = sr.Snapshot.Aggregate().Bits
			}
		}
		if gotHead != wantHead {
			return fmt.Errorf("step %d verify agg=%d headSeq mismatch: got=%d want=%d", idx, a, gotHead, wantHead)
		}
		if gotSnap != snapSeq[a] {
			return fmt.Errorf("step %d verify agg=%d snapSeq mismatch: got=%d want=%d", idx, a, gotSnap, snapSeq[a])
		}
		if gotBits != snapBits[a] {
			return fmt.Errorf("step %d verify agg=%d snapBits mismatch: got=%+v want=%+v", idx, a, gotBits, snapBits[a])
		}
		evs, err := es.GetEventsByIDSinceSeqNr(ctx, aid, 1)
		if err != nil {
			return fmt.Errorf("step %d verify GetEventsByIDSinceSeqNr(%d): %w", idx, a, err)
		}
		gotSeqs := make([]int, 0, len(evs))
		for _, ev := range evs {
			gotSeqs = append(gotSeqs, int(ev.SeqNr()))
		}
		wantSeqs := make([]int, 0, maxSeq)
		for k := 1; k <= maxSeq; k++ {
			if _, ok := journal[a*(maxSeq+1)+k]; ok {
				wantSeqs = append(wantSeqs, k)
			}
		}
		if fmt.Sprint(gotSeqs) != fmt.Sprint(wantSeqs) {
			return fmt.Errorf("step %d verify agg=%d journal seqs mismatch: got=%v want=%v", idx, a, gotSeqs, wantSeqs)
		}
	}
	return nil
}
