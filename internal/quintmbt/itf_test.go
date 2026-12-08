package quintmbt

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	eventstore "github.com/j5ik2o/event-store-adapter-go/v5"
)

func TestSeqBitsOps(t *testing.T) {
	var empty seqBits
	if maxBit(empty, 0) != 0 {
		t.Fatalf("maxBit(empty, 0) = %d, want 0", maxBit(empty, 0))
	}
	b := addBit(addBit(empty, 1), 3)
	if !b.S1 || b.S2 || !b.S3 || b.S4 || b.S5 {
		t.Fatalf("addBit unexpected: %+v", b)
	}
	if maxBit(b, 0) != 3 || maxBit(b, 4) != 4 {
		t.Fatalf("maxBit unexpected: (0)=%d (4)=%d", maxBit(b, 0), maxBit(b, 4))
	}
	p2 := prefixBits(2, 4)
	if !p2.S1 || !p2.S2 || p2.S3 || p2.S4 || p2.S5 {
		t.Fatalf("prefixBits(2,4) = %+v", p2)
	}
	if !overlapsBits(b, p2) {
		t.Fatal("expected overlap on S1")
	}
	if overlapsBits(addBit(empty, 4), p2) {
		t.Fatal("expected no overlap between {4} and {1,2}")
	}
	p5 := prefixBits(5, 4)
	if p5.S5 {
		t.Fatalf("prefixBits(5,4) must cap at maxSeq=4: %+v", p5)
	}
}

func TestParseActionTaken(t *testing.T) {
	if _, err := parseActionTaken(json.RawMessage(`"init"`), true); err != nil {
		t.Fatalf("valid init failed: %v", err)
	}
	if _, err := parseActionTaken(json.RawMessage(`"persistEvent"`), false); err != nil {
		t.Fatalf("valid step action failed: %v", err)
	}
	for _, bad := range []string{`""`, `"unknownAction"`, `"readHeadFirst"`, `"init"`} {
		if _, err := parseActionTaken(json.RawMessage(bad), false); err == nil {
			t.Fatalf("expected error for step action %s", bad)
		}
	}
}

func TestParseVariantAndWriterStrict(t *testing.T) {
	validWriter := `{
		"phase": {"tag": "SnapshotReadDone", "value": {"#tup": []}},
		"aid": {"#bigint": "1"},
		"observedHeadSeq": {"#bigint": "2"},
		"observedHasSnap": true,
		"observedSnapSeq": {"#bigint": "1"},
		"observedSnapBits": {"s1": true, "s2": false, "s3": false, "s4": false, "s5": false},
		"loadedSeqNr": {"#bigint": "0"},
		"loadedBits": {"s1": false, "s2": false, "s3": false, "s4": false, "s5": false},
		"hadConflict": false,
		"lastError": {"tag": "NoError", "value": {"#tup": []}}
	}`
	w, err := parseModelWriter(json.RawMessage(validWriter))
	if err != nil {
		t.Fatalf("validWriter failed: %v", err)
	}
	if w.Phase != "SnapshotReadDone" || w.AID != 1 || w.ObservedHeadSeq != 2 || w.LastError != "NoError" {
		t.Fatalf("unexpected writer: %+v", w)
	}

	// Disallowed 2-phase Reader phases in stepMbt
	for _, phase := range []string{"ReadHeadOnly", "ReadSnapOnly", "BogusPhase"} {
		bad := `{"phase":{"tag":"` + phase + `","value":{"#tup":[]}},"aid":{"#bigint":"1"},"observedHeadSeq":{"#bigint":"0"},"observedSnapSeq":{"#bigint":"0"},"loadedSeqNr":{"#bigint":"0"},"lastError":{"tag":"NoError","value":{"#tup":[]}}}`
		if _, err := parseModelWriter(json.RawMessage(bad)); err == nil {
			t.Fatalf("expected error for disallowed phase %q", phase)
		}
	}

	// Missing value key or non-empty #tup must be rejected
	for _, badVar := range []string{
		`{"tag":"Idle"}`,
		`{"tag":"Idle","value":{"#tup":[{"#bigint":"1"}]}}`,
		`{"tag":"","value":{"#tup":[]}}`,
	} {
		if _, err := parseUnitVariant(json.RawMessage(badVar)); err == nil {
			t.Fatalf("expected error for malformed variant %s", badVar)
		}
	}
}

func TestParseOptIntPickAndMap(t *testing.T) {
	picks := json.RawMessage(`{"w":{"tag":"Some","value":{"#bigint":"2"}},"a":{"tag":"None","value":{"#tup":[]}}}`)
	w, ok, err := parseOptIntPick(picks, "w")
	if err != nil || !ok || w != 2 {
		t.Fatalf("pick w: got (%d,%v,%v)", w, ok, err)
	}
	_, ok, err = parseOptIntPick(picks, "a")
	if err != nil || ok {
		t.Fatalf("pick a: got ok=%v err=%v", ok, err)
	}
	badNone := json.RawMessage(`{"a":{"tag":"None","value":{"#tup":[{"#bigint":"1"}]}}}`)
	if _, _, err := parseOptIntPick(badNone, "a"); err == nil {
		t.Fatal("expected error for None with non-empty #tup")
	}

	m1, err := parseIntMap(json.RawMessage(`{"#map":[[{"#bigint":"1"},{"#bigint":"10"}],[{"#bigint":"2"},{"#bigint":"20"}]]}`))
	m2, err2 := parseIntMap(json.RawMessage(`{"#map":[[{"#bigint":"2"},{"#bigint":"20"}],[{"#bigint":"1"},{"#bigint":"10"}]]}`))
	if err != nil || err2 != nil || !reflect.DeepEqual(m1, m2) {
		t.Fatalf("order-independent map failed: %v %v %v %v", m1, m2, err, err2)
	}

	bitsMap, err := parseSeqBitsMap(json.RawMessage(`{"#map":[[{"#bigint":"1"},{"s1":true,"s2":false,"s3":false,"s4":false,"s5":false}]]}`))
	if err != nil || !bitsMap[1].S1 || bitsMap[1].S2 {
		t.Fatalf("parseSeqBitsMap failed: %+v %v", bitsMap, err)
	}

	writersMap, err := parseWritersMap(json.RawMessage(`{"#map":[[{"#bigint":"1"},{"phase":{"tag":"Idle","value":{"#tup":[]}},"aid":{"#bigint":"0"},"observedHeadSeq":{"#bigint":"0"},"observedHasSnap":false,"observedSnapSeq":{"#bigint":"0"},"observedSnapBits":{"s1":false,"s2":false,"s3":false,"s4":false,"s5":false},"loadedSeqNr":{"#bigint":"0"},"loadedBits":{"s1":false,"s2":false,"s3":false,"s4":false,"s5":false},"hadConflict":false,"lastError":{"tag":"NoError","value":{"#tup":[]}}}]]}`))
	if err != nil || writersMap[1].Phase != "Idle" {
		t.Fatalf("parseWritersMap failed: %+v %v", writersMap, err)
	}

	var tr itfTrace
	if err := json.Unmarshal([]byte(`{"vars":["mbt::actionTaken"],"states":[{"mbt::actionTaken":"init"}]}`), &tr); err != nil || len(tr.Vars) != 1 || len(tr.States) != 1 {
		t.Fatalf("itfTrace unmarshal failed: %+v %v", tr, err)
	}
}

func TestClassifyWriteErrorExhaustive(t *testing.T) {
	mapped := []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, "NoError"},
		{"optimistic_lock", &eventstore.OptimisticLockError{AggregateID: "agg-1", SeqNr: 1}, "OptimisticLock"},
		{"w8", &eventstore.ContractViolationError{Rule: "W-8"}, "ContractViolationGap"},
		{"w6", &eventstore.ContractViolationError{Rule: "W-6"}, "ContractViolationZeroSeq"},
		{"w9", &eventstore.ContractViolationError{Rule: "W-9"}, "ContractViolationSnapSeq"},
	}
	for _, tc := range mapped {
		got, err := classifyWriteError(tc.err)
		if err != nil || got != tc.want {
			t.Fatalf("%s: got (%q, %v), want (%q, nil)", tc.name, got, err, tc.want)
		}
	}

	unmapped := []struct {
		name string
		err  error
	}{
		{"T-2", &eventstore.ContractViolationError{Rule: "T-2"}},
		{"T-9", &eventstore.ContractViolationError{Rule: "T-9"}},
		{"T-10", &eventstore.ContractViolationError{Rule: "T-10"}},
		{"T-11", &eventstore.ContractViolationError{Rule: "T-11"}},
		{"T-12", &eventstore.ContractViolationError{Rule: "T-12"}},
		{"T-13", &eventstore.ContractViolationError{Rule: "T-13"}},
		{"D-7", &eventstore.ContractViolationError{Rule: "D-7"}},
		{"BT-16", &eventstore.ContractViolationError{Rule: "BT-16"}},
		{"unknown_rule", &eventstore.ContractViolationError{Rule: "X-99"}},
		{"serialization", &eventstore.SerializationError{Cause: errors.New("bad json")}},
		{"configuration", &eventstore.ConfigurationError{Cause: errors.New("bad cfg")}},
		{"storage", &eventstore.StorageError{Cause: errors.New("io fail")}},
		{"unclassified", errors.New("plain error")},
	}
	for _, tc := range unmapped {
		if got, err := classifyWriteError(tc.err); err == nil {
			t.Fatalf("%s: expected error, got %q", tc.name, got)
		}
	}
}

func TestParseQuintCmd(t *testing.T) {
	bin, args, err := parseQuintCmd("", false)
	if err != nil || bin != "quint" || len(args) != 0 {
		t.Fatalf("unset: got (%q, %v, %v)", bin, args, err)
	}
	bin, args, err = parseQuintCmd("npx --yes @informalsystems/quint@0.32.0", true)
	if err != nil || bin != "npx" || !reflect.DeepEqual(args, []string{"--yes", "@informalsystems/quint@0.32.0"}) {
		t.Fatalf("npx: got (%q, %v, %v)", bin, args, err)
	}
	for _, empty := range []string{"", "   ", " \t\n "} {
		if _, _, err := parseQuintCmd(empty, true); err == nil {
			t.Fatalf("expected error for set QUINT_CMD=%q", empty)
		}
	}
}
