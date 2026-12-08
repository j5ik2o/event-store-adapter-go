// -*- mode: Bluespec; -*-
//
// event-store-adapter-go の DynamoDB EventStore OCC モデル（dynamodb_occ.qnt）を
// quint run --mbt --out-itf により Go の実 EventStore 実装（Memory / SQLite）へ
// 接続するための MBT ラッパー。
// 2 相非原子的 BatchGetItem 読取り（readHeadFirst / readSnapshotSecond /
// readSnapshotFirst / readHeadSecond）および 2 相リトライ（retryAfterConflict）を
// 単一原子的 GetLatestSnapshotByID アクション（readLatestSnapshot /
// retryReadLatestSnapshot）へ置換し、stepMbt では .then() を使用しない。

module dynamodbOccMbt {
  import dynamodb_occ(
    AGGREGATES = 1.to(2),
    WRITERS = 1.to(3),
    MAX_SEQ = 4,
    CHECK_HEAD_OCC = true,
    CHECK_JOURNAL_NOT_EXISTS = true,
    CHECK_SNAPSHOT_SEQ_MATCH = true,
    ATOMIC_TX = true,
    REPLAY_FROM_SNAP_PLUS_ONE = true
  ) as occ from "./dynamodb_occ"

  action readLatestSnapshot(w: int, a: int): bool = all {
    occ::WRITERS.contains(w),
    occ::AGGREGATES.contains(a),
    occ::writers.get(w).phase == occ::Idle,
    val hSeq = occ::headSeq.get(a)
    val curSnapSeq = occ::snapSeq.get(a)
    val hasSnap = hSeq > 0 and curSnapSeq > 0
    val obsSnapSeq = if (hasSnap) curSnapSeq else 0
    val obsSnapBits = if (hasSnap) occ::snapBits.get(a) else occ::emptyBits
    val nextW = {
      ...occ::idleWriter,
      phase: occ::SnapshotReadDone,
      aid: a,
      observedHeadSeq: hSeq,
      observedHasSnap: hasSnap,
      observedSnapSeq: obsSnapSeq,
      observedSnapBits: obsSnapBits,
    }
    all {
      occ::journal' = occ::journal,
      occ::headSeq' = occ::headSeq,
      occ::headLastEventId' = occ::headLastEventId,
      occ::snapSeq' = occ::snapSeq,
      occ::snapBits' = occ::snapBits,
      occ::writers' = occ::writers.put(w, nextW),
      occ::nextEventId' = occ::nextEventId,
      occ::commitLog' = occ::commitLog,
      occ::commitCount' = occ::commitCount,
      occ::flags' = occ::flags,
    },
  }

  action retryReadLatestSnapshot(w: int): bool = all {
    occ::WRITERS.contains(w),
    occ::writers.get(w).phase == occ::Conflict,
    val curW = occ::writers.get(w)
    val a = curW.aid
    val hSeq = occ::headSeq.get(a)
    val curSnapSeq = occ::snapSeq.get(a)
    val hasSnap = hSeq > 0 and curSnapSeq > 0
    val obsSnapSeq = if (hasSnap) curSnapSeq else 0
    val obsSnapBits = if (hasSnap) occ::snapBits.get(a) else occ::emptyBits
    val nextW = {
      ...occ::idleWriter,
      phase: occ::SnapshotReadDone,
      aid: a,
      observedHeadSeq: hSeq,
      observedHasSnap: hasSnap,
      observedSnapSeq: obsSnapSeq,
      observedSnapBits: obsSnapBits,
      hadConflict: true,
    }
    all {
      occ::journal' = occ::journal,
      occ::headSeq' = occ::headSeq,
      occ::headLastEventId' = occ::headLastEventId,
      occ::snapSeq' = occ::snapSeq,
      occ::snapBits' = occ::snapBits,
      occ::writers' = occ::writers.put(w, nextW),
      occ::nextEventId' = occ::nextEventId,
      occ::commitLog' = occ::commitLog,
      occ::commitCount' = occ::commitCount,
      occ::flags' = occ::flags,
    },
  }

  action init = occ::init

  action stepMbt: bool = any {
    {
      nondet w = occ::WRITERS.oneOf()
      nondet a = occ::AGGREGATES.oneOf()
      readLatestSnapshot(w, a)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      retryReadLatestSnapshot(w)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      occ::readEventsSince(w)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      occ::persistEvent(w)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      occ::persistEventAndSnapshot(w)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      occ::finishReadOnly(w)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      nondet a = occ::AGGREGATES.oneOf()
      occ::attemptGapWrite(w, a)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      nondet a = occ::AGGREGATES.oneOf()
      occ::attemptZeroSeqWrite(w, a)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      occ::attemptMismatchedSnapshotWrite(w)
    },
  }

  val safety = occ::safety
}

module dynamodbOccHighContentionMbt {
  import dynamodb_occ(
    AGGREGATES = Set(1),
    WRITERS = 1.to(3),
    MAX_SEQ = 5,
    CHECK_HEAD_OCC = true,
    CHECK_JOURNAL_NOT_EXISTS = true,
    CHECK_SNAPSHOT_SEQ_MATCH = true,
    ATOMIC_TX = true,
    REPLAY_FROM_SNAP_PLUS_ONE = true
  ) as occ from "./dynamodb_occ"

  action readLatestSnapshot(w: int, a: int): bool = all {
    occ::WRITERS.contains(w),
    occ::AGGREGATES.contains(a),
    occ::writers.get(w).phase == occ::Idle,
    val hSeq = occ::headSeq.get(a)
    val curSnapSeq = occ::snapSeq.get(a)
    val hasSnap = hSeq > 0 and curSnapSeq > 0
    val obsSnapSeq = if (hasSnap) curSnapSeq else 0
    val obsSnapBits = if (hasSnap) occ::snapBits.get(a) else occ::emptyBits
    val nextW = {
      ...occ::idleWriter,
      phase: occ::SnapshotReadDone,
      aid: a,
      observedHeadSeq: hSeq,
      observedHasSnap: hasSnap,
      observedSnapSeq: obsSnapSeq,
      observedSnapBits: obsSnapBits,
    }
    all {
      occ::journal' = occ::journal,
      occ::headSeq' = occ::headSeq,
      occ::headLastEventId' = occ::headLastEventId,
      occ::snapSeq' = occ::snapSeq,
      occ::snapBits' = occ::snapBits,
      occ::writers' = occ::writers.put(w, nextW),
      occ::nextEventId' = occ::nextEventId,
      occ::commitLog' = occ::commitLog,
      occ::commitCount' = occ::commitCount,
      occ::flags' = occ::flags,
    },
  }

  action retryReadLatestSnapshot(w: int): bool = all {
    occ::WRITERS.contains(w),
    occ::writers.get(w).phase == occ::Conflict,
    val curW = occ::writers.get(w)
    val a = curW.aid
    val hSeq = occ::headSeq.get(a)
    val curSnapSeq = occ::snapSeq.get(a)
    val hasSnap = hSeq > 0 and curSnapSeq > 0
    val obsSnapSeq = if (hasSnap) curSnapSeq else 0
    val obsSnapBits = if (hasSnap) occ::snapBits.get(a) else occ::emptyBits
    val nextW = {
      ...occ::idleWriter,
      phase: occ::SnapshotReadDone,
      aid: a,
      observedHeadSeq: hSeq,
      observedHasSnap: hasSnap,
      observedSnapSeq: obsSnapSeq,
      observedSnapBits: obsSnapBits,
      hadConflict: true,
    }
    all {
      occ::journal' = occ::journal,
      occ::headSeq' = occ::headSeq,
      occ::headLastEventId' = occ::headLastEventId,
      occ::snapSeq' = occ::snapSeq,
      occ::snapBits' = occ::snapBits,
      occ::writers' = occ::writers.put(w, nextW),
      occ::nextEventId' = occ::nextEventId,
      occ::commitLog' = occ::commitLog,
      occ::commitCount' = occ::commitCount,
      occ::flags' = occ::flags,
    },
  }

  action init = occ::init

  action stepMbt: bool = any {
    {
      nondet w = occ::WRITERS.oneOf()
      nondet a = occ::AGGREGATES.oneOf()
      readLatestSnapshot(w, a)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      retryReadLatestSnapshot(w)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      occ::readEventsSince(w)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      occ::persistEvent(w)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      occ::persistEventAndSnapshot(w)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      occ::finishReadOnly(w)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      nondet a = occ::AGGREGATES.oneOf()
      occ::attemptGapWrite(w, a)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      nondet a = occ::AGGREGATES.oneOf()
      occ::attemptZeroSeqWrite(w, a)
    },
    {
      nondet w = occ::WRITERS.oneOf()
      occ::attemptMismatchedSnapshotWrite(w)
    },
  }

  val safety = occ::safety
}
