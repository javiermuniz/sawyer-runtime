// The old rules of the store: one module for each fault constant of
// store_protocol.qnt. A module sets one fault constant to true. Each module
// has the fixed run `counterexampleTest`, which states the broken invariant.
// specs/kernel/store_cases.tsv has one row for each module. The gate gives
// each check a copy of this file with one module: see quint_one in
// specs/check-lib.sh. The control for CREATE_OVER_IMAGE is in store_fixed.qnt.
//
// The first group has the switches of store_fixed. The faults of the second
// group change the cleanup of an import call. That cleanup is not in the
// model if RETRY_SOURCE_CLEANUP is true. Thus the second group has
// RETRY_SOURCE_CLEANUP=false and ALLOW_ERASE=false. `store_import_once` has
// these switches and no fault: the gate checks `Safe` for it.
module store_import_once {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=false,ALLOW_ERASE=false,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
}

// The cleanup of the source runs before an image is durable.
module store_early_cleanup {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=true,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = init.then(Acquire(1)).then(Open).then(Cleanup(false,1))
    .expect(not(CleanupHasAuthority))
}

// Open reads a deleted image as absent, and the old source comes back.
module store_fallback_legacy {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=true,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initDeletedDirty.then(Acquire(1)).then(Open)
    .expect(not(NoResurrection))
}

// A failed commit does not fence the store.
module store_continue_failed {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=true,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageWrite).then(Commit(0)).then(StageWrite)
    .expect(not(NoWriteAfterFailure))
}

// An erase starts while the source and the temporary file have bytes.
module store_erase_dirty {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=true,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageErase(true)).then(Commit(1))
    .expect(not(NoEraseBeforeCleanup))
}

// A cleanup that is not durable permits an erase.
module store_volatile_cleanup {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=true,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(Cleanup(false,1)).then(Cleanup(true,1)).then(StageErase(true)).then(Commit(1))
    .expect(not(NoEraseBeforeCleanup))
}

// A second process gets the lease while the first one has it.
module store_double_lease {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=true,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = init.then(Acquire(1)).then(Acquire(2))
    .expect(not(OneLease))
}

// An import starts from a source that is not valid.
module store_skip_import_check {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=true,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initInvalidLegacy.then(Acquire(1)).then(Open).then(StageImport).then(Commit(1))
    .expect(not(CheckedImport))
}

// A delete installs an absent image and not a tombstone.
module store_drop_tombstone {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=true,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initPreserved.then(Acquire(1)).then(Open).then(StageErase(true)).then(Commit(1))
    .expect(not(NoResurrection))
}

// A commit gives its answer before the image is durable.
module store_ack_before_durable {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=true,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageWrite).then(Commit(1))
    .expect(not(AckIsCommitted))
}

// A delete with no write gives its answer while old bytes stay.
module store_empty_delete_dirty {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=true,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initDeletedDirty.then(Acquire(1)).then(Open).then(NoWriteErase(true))
    .expect(not(NoEraseBeforeCleanup))
}

// The first write ignores a source that is not imported.
module store_write_over_legacy {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=true,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = init.then(Acquire(1)).then(Open).then(StageWrite).then(Commit(1))
    .expect(not(NoFirstWriteOverLegacy))
}

// An erase of an absent store installs an image.
module store_erase_absent {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=true,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initAbsent.then(Acquire(1)).then(Open).then(StageErase(false)).then(Commit(1))
    .expect(not(NoImageForAbsentErase))
}

// The delete of a broken store records the erase before the cleanup.
module store_ack_broken_early {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=true,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initInvalidLegacy.then(Acquire(1)).then(Open).then(StageBrokenDelete).then(Commit(1))
    .expect(not(NoEraseBeforeCleanup))
}

// A handle from before a reload can write.
module store_old_slot_writes {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=true,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(Bind).then(Reload(1)).then(HandleWrite(1))
    .expect(not(NoWriteAfterFailure))
}

// A reload makes the store available with an image that is not durable.
module store_reload_unsynced {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=true,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageWrite).then(Commit(2)).then(Reload(1))
    .expect(not(AvailableIsDurable))
}

// A read refuses a file with a torn last frame.
module store_reject_torn {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=true,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageAppend(0)).then(WriteAppend("short")).then(Crash(true)).then(Acquire(2)).then(Open)
    .expect(not(PrefixReadCorrect))
}

// A read goes past a damaged frame and returns the last frame.
module store_skip_damaged {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=true,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initInteriorDamage.then(Acquire(1)).then(Open)
    .expect(not(PrefixReadCorrect))
}

// An append gives its answer before the flush.
module store_append_ack_early {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=true,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initWritten.then(AcknowledgeAppend)
    .expect(not(AckIsCommitted))
}

// A snapshot keeps the payload of the old base.
module store_stale_snapshot {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=true,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageWrite).then(Commit(1))
    .expect(not(SnapshotImageCorrect))
}

// An erase appends a frame, and the old bytes stay in the file.
module store_append_erase {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=true,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initPreserved.then(Acquire(1)).then(Open).then(StageErase(false)).then(WriteAppend("good")).then(FlushAppend(1)).then(AcknowledgeAppend)
    .expect(not(ErasedBytesGone))
}

// An append goes to a tail that is above the limit.
module store_unbounded_tail {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=true,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initTailLarge.then(Acquire(1)).then(Open).then(StageAppend(0))
    .expect(not(BoundedTailChoice))
}

// A preserve drops the payload.
module store_preserve_as_erase {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=true,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(StagePreserve).then(Commit(1))
    .expect(not(PreserveInstalledWhole))
}

// A later call removes the selected source with no import call.
module store_retry_selected_source {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=false,ALLOW_ERASE=false,RETRY_SELECTED_SOURCE=true,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initSourceLeftover.then(Cleanup(false,1))
    .expect(not(SourceRemovalInCall))
}

// The cleanup removes the source that the call did not import.
module store_wrong_source {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=false,ALLOW_ERASE=false,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=true,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initSources.then(Acquire(1)).then(Open).then(StageImport).then(Commit(1)).then(Cleanup(false,1))
    .expect(not(SourceRemovalMatchesImport))
}

// The permit to remove the source stays after the import call returns.
module store_keep_return_permit {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=false,ALLOW_ERASE=false,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=true,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initSources.then(Acquire(1)).then(Open).then(StageImport).then(Commit(1)).then(EndImport).then(Cleanup(false,1))
    .expect(not(SourceRemovalInCall))
}

// The permit to remove the source stays after a reload.
module store_keep_reload_permit {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=false,ALLOW_ERASE=false,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=true,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initSources.then(Acquire(1)).then(Open).then(StageImport).then(Commit(1)).then(Reload(1)).then(Cleanup(false,1))
    .expect(not(SourceRemovalInCall))
}

// A failed import commit gives the permit to remove the source.
module store_keep_error_permit {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=false,ALLOW_ERASE=false,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=true,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initSources.then(Acquire(1)).then(Open).then(StageImport).then(Commit(0)).then(Cleanup(false,1))
    .expect(not(SourceRemovalInCall))
}

// The import of a prefix permits the removal of the complete source.
module store_clean_prefix {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=false,ALLOW_ERASE=false,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=true,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initPrefixSource.then(Acquire(1)).then(Open).then(StageImport).then(Commit(1)).then(Cleanup(false,1))
    .expect(not(SourceRemovalInCall))
}

// One import call tries the removal two times.
module store_repeat_import_cleanup {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=false,ALLOW_ERASE=false,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=true,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initSources.then(Acquire(1)).then(Open).then(StageImport).then(Commit(1)).then(Cleanup(false,0)).then(Cleanup(false,0))
    .expect(not(ImportCleanupOnce))
}

// The cleanup replaces the source with an empty file.
module store_empty_replace_failed_unlink {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=false,ALLOW_ERASE=false,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=true).* from "./store_protocol"
  run counterexampleTest = initSources.then(Acquire(1)).then(Open).then(StageImport).then(Commit(1)).then(Cleanup(false,1))
    .expect(not(RetainedSourcesUnchanged))
}
