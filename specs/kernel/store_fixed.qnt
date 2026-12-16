// Separate entry point keeps Quint verification JSON below its serialization limit.
// All policies share store_protocol.qnt; fixed and fault expectations are unchanged.
module store_fixed {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=false,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
}

module store_create_over_image {
  import store_protocol(COMPACTION_CADENCE=false,CREATE_OVER_IMAGE=true,EARLY_CLEANUP=false,FALLBACK_LEGACY=false,CONTINUE_FAILED=false,ERASE_DIRTY=false,VOLATILE_CLEANUP=false,DOUBLE_LEASE=false,SKIP_IMPORT_CHECK=false,DROP_TOMBSTONE=false,ACK_BEFORE_DURABLE=false,EMPTY_DELETE_DIRTY=false,WRITE_OVER_LEGACY=false,ERASE_ABSENT=false,ACK_BROKEN_EARLY=false,OLD_SLOT_WRITES=false,RELOAD_UNSYNCED=false,REJECT_TORN=false,SKIP_DAMAGED=false,APPEND_ACK_EARLY=false,STALE_SNAPSHOT=false,APPEND_ERASE=false,UNBOUNDED_TAIL=false,PRESERVE_AS_ERASE=false,RETRY_SOURCE_CLEANUP=true,ALLOW_ERASE=true,RETRY_SELECTED_SOURCE=false,WRONG_SOURCE=false,KEEP_RETURN_PERMIT=false,KEEP_RELOAD_PERMIT=false,KEEP_ERROR_PERMIT=false,CLEAN_PREFIX=false,REPEAT_IMPORT_CLEANUP=false,EMPTY_REPLACE_FAILED_UNLINK=false).* from "./store_protocol"
  run counterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageCreate).then(Commit(1))
    .expect(not(NoCreateOverExistingImage))
  run corruptCounterexampleTest = initCorrupt.then(Acquire(1)).then(Open).then(StageCreate).then(Commit(1))
    .expect(not(NoCreateOverExistingImage))
  run lostReplyCounterexampleTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageCreate).then(Commit(2))
    .expect(not(NoCreateOverExistingImage))
  run deletedCounterexampleTest = initDeletedDirty.then(Acquire(1)).then(Open).then(StageCreate).then(Commit(1))
    .expect(not(NoCreateOverExistingImage))
}
