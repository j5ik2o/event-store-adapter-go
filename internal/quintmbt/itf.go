package quintmbt

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	eventstore "github.com/j5ik2o/event-store-adapter-go/v5"
)

type seqBits struct {
	S1 bool `json:"s1"`
	S2 bool `json:"s2"`
	S3 bool `json:"s3"`
	S4 bool `json:"s4"`
	S5 bool `json:"s5"`
}

func addBit(b seqBits, k int) seqBits {
	switch k {
	case 1:
		b.S1 = true
	case 2:
		b.S2 = true
	case 3:
		b.S3 = true
	case 4:
		b.S4 = true
	case 5:
		b.S5 = true
	}
	return b
}

func overlapsBits(x, y seqBits) bool {
	return (x.S1 && y.S1) ||
		(x.S2 && y.S2) ||
		(x.S3 && y.S3) ||
		(x.S4 && y.S4) ||
		(x.S5 && y.S5)
}

func prefixBits(n, maxSeq int) seqBits {
	return seqBits{
		S1: 1 <= n && 1 <= maxSeq,
		S2: 2 <= n && 2 <= maxSeq,
		S3: 3 <= n && 3 <= maxSeq,
		S4: 4 <= n && 4 <= maxSeq,
		S5: 5 <= n && 5 <= maxSeq,
	}
}

func maxBit(b seqBits, fallback int) int {
	switch {
	case b.S5 && 5 > fallback:
		return 5
	case b.S4 && 4 > fallback:
		return 4
	case b.S3 && 3 > fallback:
		return 3
	case b.S2 && 2 > fallback:
		return 2
	case b.S1 && 1 > fallback:
		return 1
	default:
		return fallback
	}
}

type itfTrace struct {
	Vars   []string                     `json:"vars"`
	States []map[string]json.RawMessage `json:"states"`
}

type itfVariant struct {
	Tag   string          `json:"tag"`
	Value json.RawMessage `json:"value"`
}

type modelWriter struct {
	Phase            string
	AID              int
	ObservedHeadSeq  int
	ObservedHasSnap  bool
	ObservedSnapSeq  int
	ObservedSnapBits seqBits
	LoadedSeqNr      int
	LoadedBits       seqBits
	HadConflict      bool
	LastError        string
}

func parseInt(raw json.RawMessage) (int, error) {
	if len(raw) == 0 {
		return 0, errors.New("empty integer raw message")
	}
	var bi struct {
		BigInt *string `json:"#bigint"`
	}
	if err := json.Unmarshal(raw, &bi); err == nil && bi.BigInt != nil {
		return strconv.Atoi(*bi.BigInt)
	}
	var n int
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0, fmt.Errorf("parseInt %s: %w", string(raw), err)
	}
	return n, nil
}

func parseVariant(raw json.RawMessage) (itfVariant, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return itfVariant{}, fmt.Errorf("variant object: %w", err)
	}
	tagRaw, hasTag := obj["tag"]
	valRaw, hasVal := obj["value"]
	if !hasTag || !hasVal {
		return itfVariant{}, fmt.Errorf("variant requires both tag and value: %s", string(raw))
	}
	var tag string
	if err := json.Unmarshal(tagRaw, &tag); err != nil || tag == "" {
		return itfVariant{}, fmt.Errorf("variant tag must be non-empty string: %s", string(raw))
	}
	return itfVariant{Tag: tag, Value: valRaw}, nil
}

func parseUnitVariant(raw json.RawMessage) (string, error) {
	v, err := parseVariant(raw)
	if err != nil {
		return "", err
	}
	if err := assertEmptyTuple(v.Value); err != nil {
		return "", fmt.Errorf("unit variant %q: %w", v.Tag, err)
	}
	return v.Tag, nil
}

func assertEmptyTuple(raw json.RawMessage) error {
	var tup struct {
		Items *[]json.RawMessage `json:"#tup"`
	}
	if err := json.Unmarshal(raw, &tup); err != nil || tup.Items == nil || len(*tup.Items) != 0 {
		return fmt.Errorf("expected {\"#tup\": []}, got %s", string(raw))
	}
	return nil
}

func parseActionTaken(raw json.RawMessage, isInit bool) (string, error) {
	var action string
	if err := json.Unmarshal(raw, &action); err != nil {
		return "", fmt.Errorf("mbt::actionTaken: %w", err)
	}
	if isInit {
		if action != "init" {
			return "", fmt.Errorf("state 0 actionTaken=%q, want \"init\"", action)
		}
		return action, nil
	}
	switch action {
	case "readLatestSnapshot", "retryReadLatestSnapshot", "readEventsSince",
		"persistEvent", "persistEventAndSnapshot", "finishReadOnly",
		"attemptGapWrite", "attemptZeroSeqWrite", "attemptMismatchedSnapshotWrite":
		return action, nil
	default:
		return "", fmt.Errorf("invalid mbt::actionTaken %q", action)
	}
}

func parseOptIntPick(raw json.RawMessage, name string) (int, bool, error) {
	var picks map[string]json.RawMessage
	if err := json.Unmarshal(raw, &picks); err != nil {
		return 0, false, fmt.Errorf("mbt::nondetPicks: %w", err)
	}
	entry, ok := picks[name]
	if !ok {
		return 0, false, nil
	}
	v, err := parseVariant(entry)
	if err != nil {
		return 0, false, fmt.Errorf("pick %s: %w", name, err)
	}
	switch v.Tag {
	case "None":
		if err := assertEmptyTuple(v.Value); err != nil {
			return 0, false, fmt.Errorf("pick %s None: %w", name, err)
		}
		return 0, false, nil
	case "Some":
		n, err := parseInt(v.Value)
		return n, true, err
	default:
		return 0, false, fmt.Errorf("pick %s: unexpected variant tag %q", name, v.Tag)
	}
}

func parseIntMap(raw json.RawMessage) (map[int]int, error) {
	var m struct {
		Entries [][2]json.RawMessage `json:"#map"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	out := make(map[int]int, len(m.Entries))
	for _, kv := range m.Entries {
		k, err := parseInt(kv[0])
		if err != nil {
			return nil, err
		}
		v, err := parseInt(kv[1])
		if err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, nil
}

func parseSeqBitsMap(raw json.RawMessage) (map[int]seqBits, error) {
	var m struct {
		Entries [][2]json.RawMessage `json:"#map"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	out := make(map[int]seqBits, len(m.Entries))
	for _, kv := range m.Entries {
		k, err := parseInt(kv[0])
		if err != nil {
			return nil, err
		}
		var b seqBits
		if err := json.Unmarshal(kv[1], &b); err != nil {
			return nil, err
		}
		out[k] = b
	}
	return out, nil
}

func parseWritersMap(raw json.RawMessage) (map[int]modelWriter, error) {
	var m struct {
		Entries [][2]json.RawMessage `json:"#map"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	out := make(map[int]modelWriter, len(m.Entries))
	for _, kv := range m.Entries {
		k, err := parseInt(kv[0])
		if err != nil {
			return nil, err
		}
		w, err := parseModelWriter(kv[1])
		if err != nil {
			return nil, fmt.Errorf("writer %d: %w", k, err)
		}
		out[k] = w
	}
	return out, nil
}

func parseModelWriter(raw json.RawMessage) (modelWriter, error) {
	var rec struct {
		Phase            json.RawMessage `json:"phase"`
		AID              json.RawMessage `json:"aid"`
		ObservedHeadSeq  json.RawMessage `json:"observedHeadSeq"`
		ObservedHasSnap  bool            `json:"observedHasSnap"`
		ObservedSnapSeq  json.RawMessage `json:"observedSnapSeq"`
		ObservedSnapBits seqBits         `json:"observedSnapBits"`
		LoadedSeqNr      json.RawMessage `json:"loadedSeqNr"`
		LoadedBits       seqBits         `json:"loadedBits"`
		HadConflict      bool            `json:"hadConflict"`
		LastError        json.RawMessage `json:"lastError"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return modelWriter{}, err
	}
	phase, err := parseUnitVariant(rec.Phase)
	if err != nil {
		return modelWriter{}, fmt.Errorf("phase: %w", err)
	}
	switch phase {
	case "Idle", "SnapshotReadDone", "ReadyToWrite", "Conflict":
	default:
		return modelWriter{}, fmt.Errorf("disallowed WriterPhase %q in stepMbt trace", phase)
	}
	lastErr, err := parseUnitVariant(rec.LastError)
	if err != nil {
		return modelWriter{}, fmt.Errorf("lastError: %w", err)
	}
	switch lastErr {
	case "NoError", "OptimisticLock", "ContractViolationGap", "ContractViolationZeroSeq", "ContractViolationSnapSeq":
	default:
		return modelWriter{}, fmt.Errorf("unknown WriteError %q", lastErr)
	}
	aid, err := parseInt(rec.AID)
	if err != nil {
		return modelWriter{}, err
	}
	obsHead, err := parseInt(rec.ObservedHeadSeq)
	if err != nil {
		return modelWriter{}, err
	}
	obsSnap, err := parseInt(rec.ObservedSnapSeq)
	if err != nil {
		return modelWriter{}, err
	}
	loadedSeq, err := parseInt(rec.LoadedSeqNr)
	if err != nil {
		return modelWriter{}, err
	}
	return modelWriter{
		Phase:            phase,
		AID:              aid,
		ObservedHeadSeq:  obsHead,
		ObservedHasSnap:  rec.ObservedHasSnap,
		ObservedSnapSeq:  obsSnap,
		ObservedSnapBits: rec.ObservedSnapBits,
		LoadedSeqNr:      loadedSeq,
		LoadedBits:       rec.LoadedBits,
		HadConflict:      rec.HadConflict,
		LastError:        lastErr,
	}, nil
}

func classifyWriteError(err error) (string, error) {
	if err == nil {
		return "NoError", nil
	}
	var ole *eventstore.OptimisticLockError
	if errors.As(err, &ole) {
		return "OptimisticLock", nil
	}
	var cve *eventstore.ContractViolationError
	if errors.As(err, &cve) {
		switch cve.Rule {
		case "W-8":
			return "ContractViolationGap", nil
		case "W-6":
			return "ContractViolationZeroSeq", nil
		case "W-9":
			return "ContractViolationSnapSeq", nil
		default:
			return "", fmt.Errorf("unexpected ContractViolationError rule=%q: %w", cve.Rule, err)
		}
	}
	return "", fmt.Errorf("unexpected non-model error (%T): %w", err, err)
}

func parseQuintCmd(raw string, isSet bool) (string, []string, error) {
	if !isSet {
		return "quint", nil, nil
	}
	parts := strings.Fields(raw)
	if len(parts) == 0 {
		return "", nil, errors.New("QUINT_CMD is set but empty or whitespace-only")
	}
	return parts[0], parts[1:], nil
}
