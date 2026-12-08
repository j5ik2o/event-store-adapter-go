//go:build quint_mbt

package quintmbt

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	eventstore "github.com/j5ik2o/event-store-adapter-go/v5"
	"github.com/j5ik2o/event-store-adapter-go/v5/memory"
	"github.com/j5ik2o/event-store-adapter-go/v5/sqlite"
)

const (
	defaultTraces   = 50
	defaultMaxSteps = 30
	defaultSeed     = 7
)

type storeFactory func(t *testing.T) (eventstore.EventStore[mbtEvent, mbtAggregate], func())

func newMemoryFactory() storeFactory {
	return func(t *testing.T) (eventstore.EventStore[mbtEvent, mbtAggregate], func()) {
		t.Helper()
		st, err := memory.NewStore()
		if err != nil {
			t.Fatalf("memory.NewStore: %v", err)
		}
		es, err := memory.New(st, eventstore.NewJSONSerializer[mbtEvent](), eventstore.NewJSONSerializer[mbtAggregate]())
		if err != nil {
			t.Fatalf("memory.New: %v", err)
		}
		return es, func() {}
	}
}

func newSQLiteFactory() storeFactory {
	return func(t *testing.T) (eventstore.EventStore[mbtEvent, mbtAggregate], func()) {
		t.Helper()
		dbPath := filepath.Join(t.TempDir(), "mbt.db")
		ctx := context.Background()
		if err := sqlite.Initialize(ctx, dbPath, sqlite.Config{}); err != nil {
			t.Fatalf("sqlite.Initialize: %v", err)
		}
		st, err := sqlite.Open(ctx, dbPath, sqlite.Config{})
		if err != nil {
			t.Fatalf("sqlite.Open: %v", err)
		}
		es, err := sqlite.New(st, eventstore.NewJSONSerializer[mbtEvent](), eventstore.NewJSONSerializer[mbtAggregate]())
		if err != nil {
			_ = st.Close()
			t.Fatalf("sqlite.New: %v", err)
		}
		return es, func() { _ = st.Close() }
	}
}

func reproCmd(mainMod string, nTraces, maxSteps, seed int) string {
	return fmt.Sprintf(
		"quint run .github/quint/dynamodb_occ_mbt.qnt --main=%s --step=stepMbt --invariant=safety --max-samples=%d --n-traces=%d --max-steps=%d --seed=%d --mbt --out-itf='<dir>/trace_{seq}.itf.json'",
		mainMod, nTraces, nTraces, maxSteps, seed,
	)
}

func generateTraces(t *testing.T, mainMod string, nTraces, maxSteps, seed int) []string {
	t.Helper()
	rawCmd, isSet := os.LookupEnv("QUINT_CMD")
	bin, prefixArgs, err := parseQuintCmd(rawCmd, isSet)
	if err != nil {
		t.Fatalf("parseQuintCmd: %v", err)
	}
	specPath := filepath.Join("..", "..", ".github", "quint", "dynamodb_occ_mbt.qnt")
	outDir := t.TempDir()
	outPattern := filepath.Join(outDir, "trace_{seq}.itf.json")
	args := append(prefixArgs,
		"run", specPath,
		"--main="+mainMod,
		"--step=stepMbt",
		"--invariant=safety",
		fmt.Sprintf("--max-samples=%d", nTraces),
		fmt.Sprintf("--n-traces=%d", nTraces),
		fmt.Sprintf("--max-steps=%d", maxSteps),
		fmt.Sprintf("--seed=%d", seed),
		"--mbt",
		"--out-itf="+outPattern,
	)
	cmd := exec.Command(bin, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("quint run failed (%v) [QUINT_HOME=%q]\nrepro: %s\noutput:\n%s",
			err, os.Getenv("QUINT_HOME"), reproCmd(mainMod, nTraces, maxSteps, seed), string(out))
	}
	files, err := filepath.Glob(filepath.Join(outDir, "trace_*.itf.json"))
	if err != nil || len(files) != nTraces {
		t.Fatalf("expected %d traces, got %d (err=%v)\nrepro: %s",
			nTraces, len(files), err, reproCmd(mainMod, nTraces, maxSteps, seed))
	}
	sort.Strings(files)
	return files
}

type buggyStore struct {
	inner         eventstore.EventStore[mbtEvent, mbtAggregate]
	swallowOCC    bool
	dropSnapshot  bool
	misclassifyW8 bool
}

func (b *buggyStore) PersistEvent(ctx context.Context, ev eventstore.EventEnvelope[mbtEvent]) error {
	err := b.inner.PersistEvent(ctx, ev)
	if b.swallowOCC {
		var ole *eventstore.OptimisticLockError
		if errors.As(err, &ole) {
			return nil
		}
	}
	if b.misclassifyW8 {
		var cve *eventstore.ContractViolationError
		if errors.As(err, &cve) && cve.Rule == "W-8" {
			return &eventstore.OptimisticLockError{AggregateID: ev.AggregateID(), SeqNr: ev.SeqNr()}
		}
	}
	return err
}

func (b *buggyStore) PersistEventAndSnapshot(ctx context.Context, ev eventstore.EventEnvelope[mbtEvent], sn eventstore.SnapshotEnvelope[mbtAggregate]) error {
	if b.dropSnapshot && ev.SeqNr() == sn.SeqNr() {
		return b.inner.PersistEvent(ctx, ev)
	}
	err := b.inner.PersistEventAndSnapshot(ctx, ev, sn)
	if b.swallowOCC {
		var ole *eventstore.OptimisticLockError
		if errors.As(err, &ole) {
			return nil
		}
	}
	return err
}

func (b *buggyStore) GetLatestSnapshotByID(ctx context.Context, id eventstore.AggregateID) (*eventstore.SnapshotRead[mbtAggregate], error) {
	return b.inner.GetLatestSnapshotByID(ctx, id)
}

func (b *buggyStore) GetEventsByIDSinceSeqNr(ctx context.Context, id eventstore.AggregateID, seqNr eventstore.SeqNr) ([]eventstore.EventEnvelope[mbtEvent], error) {
	return b.inner.GetEventsByIDSinceSeqNr(ctx, id, seqNr)
}

func TestQuintITFMBT(t *testing.T) {
	ctx := context.Background()

	t0 := time.Now()
	stdTraces := generateTraces(t, "dynamodbOccMbt", defaultTraces, defaultMaxSteps, defaultSeed)
	tStdGen := time.Since(t0)

	t1 := time.Now()
	hcTraces := generateTraces(t, "dynamodbOccHighContentionMbt", defaultTraces, defaultMaxSteps, defaultSeed)
	tHCGen := time.Since(t1)
	t.Logf("ITF generation: std(%dx%d)=%v, highContention(%dx%d)=%v",
		defaultTraces, defaultMaxSteps, tStdGen, defaultTraces, defaultMaxSteps, tHCGen)

	backends := []struct {
		name    string
		factory storeFactory
	}{
		{"memory", newMemoryFactory()},
		{"sqlite", newSQLiteFactory()},
	}
	suites := []struct {
		name    string
		mainMod string
		maxSeq  int
		traces  []string
	}{
		{"standard", "dynamodbOccMbt", 4, stdTraces},
		{"high_contention", "dynamodbOccHighContentionMbt", 5, hcTraces},
	}

	for _, b := range backends {
		for _, s := range suites {
			t.Run(b.name+"/"+s.name, func(t *testing.T) {
				start := time.Now()
				var stats replayStats
				for _, tp := range s.traces {
					es, cleanup := b.factory(t)
					err := replayTrace(ctx, es, s.mainMod, s.maxSeq, tp, &stats)
					cleanup()
					if err != nil {
						t.Fatalf("quality-rank file %s failed: %v\nrepro: %s",
							filepath.Base(tp), err, reproCmd(s.mainMod, defaultTraces, defaultMaxSteps, defaultSeed))
					}
				}
				t.Logf("[%s/%s] PASS in %v: traces=%d steps=%d commits(ev=%d,ev+snap=%d) conflicts=%d retryReads=%d retrySuccesses=%d rejects(W8=%d,W6=%d,W9=%d)",
					b.name, s.name, time.Since(start), stats.traces, stats.steps,
					stats.eventOnlyCommits, stats.eventAndSnapCommits,
					stats.conflicts, stats.retryReads, stats.retrySuccesses,
					stats.gapRejects, stats.zeroSeqRejects, stats.mismatchedSnapReject)
				if s.name == "high_contention" && (stats.conflicts == 0 || stats.retryReads == 0 || stats.retrySuccesses == 0) {
					t.Fatalf("high_contention did not exercise conflict/retry: %+v", stats)
				}
			})
		}
	}

	negCases := []struct {
		name    string
		wrap    func(eventstore.EventStore[mbtEvent, mbtAggregate]) eventstore.EventStore[mbtEvent, mbtAggregate]
		wantSub string
	}{
		{
			name: "swallow_occ",
			wrap: func(inner eventstore.EventStore[mbtEvent, mbtAggregate]) eventstore.EventStore[mbtEvent, mbtAggregate] {
				return &buggyStore{inner: inner, swallowOCC: true}
			},
			wantSub: "err mismatch got=NoError want=OptimisticLock",
		},
		{
			name: "drop_snapshot",
			wrap: func(inner eventstore.EventStore[mbtEvent, mbtAggregate]) eventstore.EventStore[mbtEvent, mbtAggregate] {
				return &buggyStore{inner: inner, dropSnapshot: true}
			},
			wantSub: "snapSeq mismatch",
		},
		{
			name: "misclassify_w8",
			wrap: func(inner eventstore.EventStore[mbtEvent, mbtAggregate]) eventstore.EventStore[mbtEvent, mbtAggregate] {
				return &buggyStore{inner: inner, misclassifyW8: true}
			},
			wantSub: "attemptGapWrite: err mismatch got=OptimisticLock want=ContractViolationGap",
		},
	}

	for _, b := range backends {
		for _, nc := range negCases {
			t.Run("negative/"+b.name+"/"+nc.name, func(t *testing.T) {
				detected := ""
				for _, tp := range hcTraces {
					es, cleanup := b.factory(t)
					var stats replayStats
					err := replayTrace(ctx, nc.wrap(es), "dynamodbOccHighContentionMbt", 5, tp, &stats)
					cleanup()
					if err != nil {
						detected = fmt.Sprintf("%s: %v", filepath.Base(tp), err)
						break
					}
				}
				if detected == "" {
					t.Fatalf("negative control %s/%s was NOT detected", b.name, nc.name)
				}
				if !strings.Contains(detected, nc.wantSub) {
					t.Fatalf("negative control %s/%s failed with unexpected reason: %s (want %q)", b.name, nc.name, detected, nc.wantSub)
				}
				t.Logf("[negative/%s/%s] DETECTED: %s", b.name, nc.name, detected)
			})
		}
	}
}
