// D13 single-authority store. Rust refinement lives in quint_store.rs.
// Kernel lane/effects/edits supply validated opaque images. This model owns
// import, framed append/flush/ack, snapshot replacement, cleanup and fencing.
module store_protocol {
  const CREATE_OVER_IMAGE: bool
  const EARLY_CLEANUP: bool
  const FALLBACK_LEGACY: bool
  const CONTINUE_FAILED: bool
  const ERASE_DIRTY: bool
  const VOLATILE_CLEANUP: bool
  const DOUBLE_LEASE: bool
  const SKIP_IMPORT_CHECK: bool
  const DROP_TOMBSTONE: bool
  const ACK_BEFORE_DURABLE: bool
  const EMPTY_DELETE_DIRTY: bool
  const WRITE_OVER_LEGACY: bool
  const ERASE_ABSENT: bool
  const ACK_BROKEN_EARLY: bool
  const OLD_SLOT_WRITES: bool
  const RELOAD_UNSYNCED: bool
  const REJECT_TORN: bool
  const SKIP_DAMAGED: bool
  const APPEND_ACK_EARLY: bool
  const STALE_SNAPSHOT: bool
  const APPEND_ERASE: bool
  const COMPACTION_CADENCE: bool
  const UNBOUNDED_TAIL: bool
  const PRESERVE_AS_ERASE: bool
  // Host policies: fixed-source chat retries cleanup; Sawyer does not erase.
  const RETRY_SOURCE_CLEANUP: bool
  const ALLOW_ERASE: bool
  const RETRY_SELECTED_SOURCE: bool
  const WRONG_SOURCE: bool
  const KEEP_RETURN_PERMIT: bool
  const KEEP_RELOAD_PERMIT: bool
  const KEEP_ERROR_PERMIT: bool
  const CLEAN_PREFIX: bool
  const REPEAT_IMPORT_CLEANUP: bool
  const EMPTY_REPLACE_FAILED_UNLINK: bool
  // active includes all unsealed branch records, including settings-only tree
  // entries. Provider input selection is owned by edits.qnt, not this store.
  type Image = {kind:str,revision:int,payload:Set[int],active:Set[int]}
  // A frame's shape abstracts byte-level checksum/length fixtures. A good
  // prefix authenticates the length against accidental damage, not an actor.
  type Frame = {previous:int,image:Image,shape:str}
  type File = {base:Image,frames:List[Frame]}
  type Scan = {image:Image,kept:List[Frame],stopped:bool}
  type Physical = {visible:File,durable:File,method:str,phase:str}
  type Read = {expected:Image,actual:Image}
  type Source = {exists:bool,payload:Set[int],stableExists:bool,stablePayload:Set[int],
    prefix:Set[int],complete:bool,valid:bool,initialExists:bool,initialPayload:Set[int]}
  type ImportCall = {id:int,source:int,open:bool,eligible:bool,complete:bool,
    checked:bool,equal:bool,input:Set[int],prefix:Set[int],image:Image}
  type Removal = {target:int,call:ImportCall,stable:Image}
  type State = {disk:Image,stable:Image,memory:Image,stage:Image,kind:str,
    mode:str,leases:Set[int],actor:int,legacy:Set[int],stableLegacy:Set[int],
    temporary:Set[int],stableTemporary:Set[int],legacyValid:bool,renderEqual:bool,
    crashes:int,slot:int,nextSlot:int,handles:Set[int],physical:Physical,sources:int->Source,selected:int,call:ImportCall}
  type Import = {checked:bool,equal:bool,source:Set[int],image:Set[int],prior:Image,sourceName:int,prefix:Set[int],complete:bool}
  type Erase = {legacy:Set[int],stableLegacy:Set[int],temporary:Set[int],stableTemporary:Set[int]}
  type Origin = {operation:str,prior:str}
  type Ghost = {imageOrigins:List[Origin],commits:Set[Image],acknowledged:Set[Image],imports:List[Import],
    cleanup:List[Image],erases:List[Erase],deleted:bool,failed:bool,revoked:Set[int],
    writesAfterFailure:List[bool],staleWrites:List[bool],firstWrites:List[Set[int]],eraseOrigins:List[str],reads:List[Read],erasedFiles:List[Set[int]],appendChoices:List[int],snapshots:List[Read],preserveBase:Image,preserves:List[Read],boundSources:Set[int],sourceCleanupCalls:List[Removal]}
  pure val ABSENT:Image = {kind:"absent",revision:0,payload:Set(),active:Set()}
  pure val LIVE:Image = {kind:"live",revision:1,payload:Set(1),active:Set(1)}
  pure val DELETED:Image = {kind:"deleted",revision:2,payload:Set(),active:Set()}
  // A refused decode supplies no trustworthy revision. Explicit deletion starts
  // a new tombstone revision at one, without claiming the unreadable sequence.
  pure val CORRUPT:Image = {kind:"corrupt",revision:0,payload:Set(1),active:Set(1)}
  pure def snapshot(image:Image):File = {base:image,frames:[]}
  // Check the prefix before trusting a declared length. An invalid prefix
  // ends the scan, even with garbage after it. Media damage to a flushed
  // prefix can therefore hide later frames: outside A-DURABLE-PREFIX.
  pure def scan(file:File):Scan = file.frames.foldl(
    {image:file.base,kept:[],stopped:file.base.kind=="corrupt"},(acc,f)=>{
      val final=acc.kept.length()==file.frames.length()-1
      if(acc.stopped) acc
      else if(Set("prefix","zero").contains(f.shape) or (final and Set("short","payload").contains(f.shape))) acc.with("stopped",true)
      else if(f.shape=="good" and f.previous==acc.image.revision and f.image.revision==f.previous+1 and f.image.kind!="corrupt")
        {image:f.image,kept:acc.kept.append(f),stopped:false}
      else {image:CORRUPT,kept:acc.kept,stopped:true}
    })
  pure def readFile(file:File):Image = {
    val got=scan(file)
    if(REJECT_TORN and got.image.kind!="corrupt" and got.kept.length()!=file.frames.length()) CORRUPT
    else if(SKIP_DAMAGED and got.image.kind=="corrupt" and file.frames.length()>0) file.frames[file.frames.length()-1].image
    else got.image
  }
  pure def certified(file:File):File = {
    val got=scan(file)
    if(got.image.kind=="corrupt") file else file.with("frames",got.kept)
  }
  pure def bytesIn(file:File):Set[int] = file.frames.foldl(file.base.payload,(payload,f)=>payload.union(f.image.payload))
  pure def physical(file:File):Physical = {visible:file,durable:file,method:"replace",phase:""}
  pure def nextFrame(image:Image,shape:str):Frame = {previous:image.revision-1,image:image,shape:shape}
  pure val SECOND:Image = {kind:"live",revision:2,payload:Set(1,3),active:Set(1,3)}
  pure val THIRD:Image = {kind:"live",revision:3,payload:Set(1,3,4),active:Set(1,3,4)}
  pure val FOURTH:Image = {kind:"live",revision:4,payload:Set(1,3,4,5),active:Set(1,3,4,5)}
  pure val PRESERVED:Image = SECOND.with("active",Set())
  pure val TAIL_LIMIT = 2
  var k:State
  var g:Ghost
  pure def inputFile(payload:Set[int],valid:bool):Source = {
    exists:payload.size()>0,payload:payload,stableExists:payload.size()>0,stablePayload:payload,
    prefix:payload,complete:true,valid:valid,initialExists:payload.size()>0,initialPayload:payload}
  pure val NO_CALL:ImportCall = {id:0,source:0,open:false,eligible:false,complete:false,
    checked:false,equal:false,input:Set(),prefix:Set(),image:ABSENT}
  // legacy/stableLegacy remain the selected-source projection for the existing
  // chat trace driver. Sources are independent physical files, not one union.
  pure def withSources(state:State,files:int->Source):State = state.with("sources",files)
    .with("legacy",files.get(state.selected).payload)
    .with("stableLegacy",files.get(state.selected).stablePayload)
    .with("legacyValid",files.get(state.selected).valid)
  val selectedInput = k.sources.get(k.selected)
  val outsideImport = RETRY_SOURCE_CLEANUP or not(k.call.open)
  pure def initialState(image:Image,source:Set[int],temps:Set[int],valid:bool,equal:bool):State = {disk:image,stable:image,memory:ABSENT,stage:ABSENT,kind:"",mode:"down",
      leases:Set(),actor:0,legacy:source,stableLegacy:source,temporary:temps,stableTemporary:temps,
      legacyValid:valid,renderEqual:equal,crashes:0,slot:0,nextSlot:0,handles:Set(),physical:physical(snapshot(image)),sources:Map(1->inputFile(source,valid),2->inputFile(Set(),true)),selected:1,call:NO_CALL}
  pure def initialGhost(image:Image):Ghost = {imageOrigins:[],commits:if(image.kind=="absent") Set() else Set(image),acknowledged:Set(),
      imports:[],cleanup:[],erases:[],deleted:image.kind=="deleted",failed:false,revoked:Set(),writesAfterFailure:[],staleWrites:[],firstWrites:[],eraseOrigins:[],reads:[],erasedFiles:[],appendChoices:[],snapshots:[],preserveBase:ABSENT,preserves:[],boundSources:Set(),sourceCleanupCalls:[]}
  action initFrom(image:Image,source:Set[int],temps:Set[int],valid:bool,equal:bool):bool = all {
    k'=initialState(image,source,temps,valid,equal),g'=initialGhost(image)}
  action init = initFrom(ABSENT,Set(1),Set(),true,true)
  action initPreserved = initFrom(PRESERVED,Set(),Set(),true,true)
  action initLiveDirty = initFrom(LIVE,Set(1),Set(1),true,true)
  action initDeletedDirty = initFrom(DELETED,Set(1),Set(1),true,true)
  action initCorrupt = initFrom(CORRUPT,Set(1),Set(),true,true)
  action initInvalidLegacy = initFrom(ABSENT,Set(1),Set(),false,true)
  action initUnequalImport = initFrom(ABSENT,Set(1),Set(),true,false)
  action initAbsent = initFrom(ABSENT,Set(),Set(),true,true)
  // Two genuinely different same-ID inputs; 99 is a torn tail, not an old writer.
  action initSources = all {
    k'=withSources(initialState(ABSENT,Set(1),Set(),true,true),
      Map(1->inputFile(Set(1),true),2->inputFile(Set(2),true))),g'=initialGhost(ABSENT)}
  action initPrefixSource = all {
    k'=withSources(initialState(ABSENT,Set(1,99),Set(),true,true),
      Map(1->inputFile(Set(1,99),true).with("prefix",Set(1)).with("complete",false),
        2->inputFile(Set(2),true))),g'=initialGhost(ABSENT)}
  action initImageLaterSource = all {
    k'=withSources(initialState(LIVE,Set(1),Set(),true,true).with("selected",2),
      Map(1->inputFile(Set(1),true),2->inputFile(Set(2),true))),g'=initialGhost(LIVE)}
  action initCorruptLaterSource = all {
    k'=withSources(initialState(CORRUPT,Set(1),Set(),true,true).with("selected",2),
      Map(1->inputFile(Set(1),true),2->inputFile(Set(2),true))),g'=initialGhost(CORRUPT)}
  // Exactly reachable after durable import, failed cleanup, and call return.
  pure val LEFTOVER_CALL:ImportCall = {id:1,source:1,open:true,eligible:true,
    complete:true,checked:true,equal:true,input:Set(1),prefix:Set(1),image:LIVE}
  pure val LEFTOVER_STATE = withSources(initialState(LIVE,Set(1),Set(),true,true),
      Map(1->inputFile(Set(1),true),2->inputFile(Set(2),true)))
    .with("actor",1).with("leases",Set(1)).with("mode","live").with("memory",LIVE)
    .with("stage",LIVE).with("call",LEFTOVER_CALL.with("open",false).with("eligible",false))
  pure val LEFTOVER_GHOST = initialGhost(LIVE)
    .with("imageOrigins",[{operation:"import",prior:"absent"}])
    .with("acknowledged",Set(LIVE)).with("writesAfterFailure",[false])
    .with("imports",[{checked:true,equal:true,source:Set(1),image:Set(1),prior:ABSENT,
      sourceName:1,prefix:Set(1),complete:true}])
    .with("cleanup",[LIVE]).with("snapshots",[{expected:LIVE,actual:LIVE}])
    .with("reads",[{expected:ABSENT,actual:ABSENT}]).with("boundSources",Set(1))
    .with("sourceCleanupCalls",[{target:1,call:LEFTOVER_CALL,stable:LIVE}])
  action initSourceLeftover = all {k'=LEFTOVER_STATE,g'=LEFTOVER_GHOST}
  // Same full reachable history as LEFTOVER, but unlink is visible and its
  // namespace durability is unknown. Original durable bytes remain possible.
  pure val UNCERTAIN_STATE = withSources(LEFTOVER_STATE,LEFTOVER_STATE.sources.set(1,
    LEFTOVER_STATE.sources.get(1).with("exists",false).with("payload",Set())))
  action initUncertainSource = all {k'=UNCERTAIN_STATE,g'=LEFTOVER_GHOST}
  action SelectSource(sourceName:int):bool = all {
    not(RETRY_SOURCE_CLEANUP),k.actor==0,Set(1,2).contains(sourceName),
    k'=withSources(k.with("selected",sourceName),k.sources),g'=g}
  action EndImport = all {not(RETRY_SOURCE_CLEANUP),k.call.open,k.kind=="",
    k'=k.with("call",k.call.with("open",false)
      .with("eligible",KEEP_RETURN_PERMIT and k.call.eligible)),g'=g}
  action Release = all {not(RETRY_SOURCE_CLEANUP),k.actor!=0,k.kind=="",not(k.call.open),
    k'=k.with("actor",0).with("leases",Set()).with("mode","down")
      .with("slot",0).with("nextSlot",0).with("handles",Set()).with("call",k.call.with("eligible",false)),
    g'=g.with("revoked",g.revoked.union(k.handles))}
  pure val WRITTEN = initialState(LIVE,Set(),Set(),true,true)
    .with("actor",1).with("leases",Set(1)).with("mode","live").with("memory",LIVE)
    .with("stage",SECOND).with("kind","write").with("disk",SECOND)
    .with("physical",{visible:{base:LIVE,frames:[nextFrame(SECOND,"good")]},durable:snapshot(LIVE),method:"append",phase:"written"})
  action initWritten = all {k'=WRITTEN,g'=initialGhost(LIVE)}
  action initSynced = all {k'=WRITTEN.with("stable",SECOND).with("physical",WRITTEN.physical.with("durable",WRITTEN.physical.visible).with("phase","synced")),g'=initialGhost(LIVE).with("commits",Set(LIVE,SECOND))}
  action initTailLarge = all {
    k'=initialState(FOURTH,Set(),Set(),true,true).with("physical",physical({base:LIVE,frames:[nextFrame(SECOND,"good"),nextFrame(THIRD,"good"),nextFrame(FOURTH,"good")]})),g'=initialGhost(FOURTH)}
  action initInteriorDamage = all {
    k'=initialState(CORRUPT,Set(1),Set(),true,true).with("physical",physical({base:LIVE,frames:[nextFrame(SECOND,"payload"),nextFrame(THIRD,"good")]})),g'=initialGhost(CORRUPT)}
  action initGap = all {
    k'=initialState(CORRUPT,Set(),Set(),true,true).with("physical",physical({base:LIVE,frames:[nextFrame(THIRD,"good")]})),g'=initialGhost(CORRUPT)}
  action initInvalidFinal = all {
    k'=initialState(CORRUPT,Set(),Set(),true,true).with("physical",physical({base:LIVE,frames:[nextFrame(SECOND,"semantic")]})),g'=initialGhost(CORRUPT)}
  val available = k.actor!=0 and k.leases.contains(k.actor) and k.kind=="" and k.mode!="down" and k.mode!="opening" and k.mode!="fenced"
  val clean = k.legacy.size()==0 and k.temporary.size()==0
  // A second process can ask, but cannot get the lease while this one owns it.
  action Acquire(actor:int):bool = all {
    Set(1,2).contains(actor),not(k.leases.contains(actor)),k.leases.size()==0 or DOUBLE_LEASE,
    k'=k.with("leases",k.leases.union(Set(actor))).with("actor",actor).with("mode","opening"),
    g'=g.with("failed",false).with("revoked",Set())}
  action RefusedAcquire(actor:int):bool = all {
    Set(1,2).contains(actor),not(k.leases.contains(actor)),k.leases.size()>0,not(DOUBLE_LEASE),k'=k,g'=g}
  action Open = {
    val fallback=FALLBACK_LEGACY and Set("deleted","corrupt").contains(k.disk.kind)
    val image=if(fallback) ABSENT else readFile(k.physical.visible)
    val mode=if(image.kind=="absent") (if(not(selectedInput.exists)) "absent" else "legacy") else image.kind
    all {k.mode=="opening",k.kind=="",
      k'=k.with("memory",image).with("mode",mode).with("disk",image).with("stable",image)
        .with("physical",physical(certified(k.physical.visible))),
      g'=g.with("reads",g.reads.append({expected:scan(k.physical.visible).image,actual:image}))}
  }
  // Runtime handles are volatile capabilities inside the one native lease.
  // Reload revokes every old capability without dropping that lease. A late
  // BoundStore drop can clear only its own still-current slot.
  action Bind = all {available,outsideImport,k.mode=="live",k.slot==0,k.nextSlot<3,
    k'=k.with("slot",k.nextSlot+1).with("nextSlot",k.nextSlot+1).with("handles",k.handles.union(Set(k.nextSlot+1))),g'=g}
  action DropBinding(slot:int):bool = all {k.handles.contains(slot),
    k'=k.with("handles",k.handles.exclude(Set(slot))).with("slot",if(k.slot==slot) 0 else k.slot),g'=g}
  // A visible rename is not proof of durability. Reopen must certify it
  // before returning a readable state or allowing legacy/temp cleanup.
  action Reload(outcome:int):bool = {
    val image=readFile(k.physical.visible)
    val file=certified(k.physical.visible)
    val mode=if(image.kind=="absent") (if(not(selectedInput.exists)) "absent" else "legacy") else image.kind
    all {k.actor!=0,k.leases.contains(k.actor),k.kind=="",not(Set("down","opening").contains(k.mode)),Set(0,1).contains(outcome),
      k'=if(outcome==1) k.with("call",k.call.with("open",false).with("eligible",KEEP_RELOAD_PERMIT and k.call.eligible)).with("memory",image).with("disk",image).with("mode",mode).with("slot",0)
        .with("stable",if(RELOAD_UNSYNCED) k.stable else image)
        .with("physical",{visible:file,durable:if(RELOAD_UNSYNCED) k.physical.durable else file,method:"replace",phase:""})
        else k.with("call",k.call.with("open",false).with("eligible",KEEP_RELOAD_PERMIT and k.call.eligible)).with("mode","fenced").with("temporary",k.temporary.union(k.disk.payload)).with("stableTemporary",k.stableTemporary.union(k.disk.payload)),
      g'=g.with("failed",outcome!=1).with("revoked",if(outcome==1) g.revoked.union(k.handles) else g.revoked)
        .with("reads",if(outcome==1) g.reads.append({expected:scan(k.physical.visible).image,actual:image}) else g.reads)}
  }
  action OpenFailure = all {k.mode=="opening",k.kind=="",k'=k.with("call",k.call.with("open",false).with("eligible",false)).with("mode","fenced"),g'=g.with("failed",true)}
  action RefusedHandleWrite(slot:int):bool = all {k.handles.contains(slot),slot!=k.slot,not(OLD_SLOT_WRITES),k'=k,g'=g}
  action HandleWrite(slot:int):bool = all {k.handles.contains(slot),slot==k.slot or OLD_SLOT_WRITES,
    available,outsideImport,k.mode=="live",k.memory.revision<5,
    k'=k.with("stage",{kind:"live",revision:k.memory.revision+1,payload:k.memory.payload.union(Set(k.memory.revision+2)),active:k.memory.active.union(Set(k.memory.revision+2))}).with("kind","write").with("physical",k.physical.with("method","replace").with("phase","")),
    g'=g.with("writesAfterFailure",g.writesAfterFailure.append(g.failed)).with("staleWrites",g.staleWrites.append(g.revoked.contains(slot)))}
  action StageImport = all {
    available,outsideImport,k.mode=="legacy",(k.legacyValid and k.renderEqual) or SKIP_IMPORT_CHECK,
    k'=k.with("stage",{kind:"live",revision:1,payload:selectedInput.prefix,active:selectedInput.prefix})
      .with("call",{id:k.call.id+1,source:k.selected,open:true,eligible:false,
        complete:selectedInput.complete,checked:k.legacyValid,equal:k.renderEqual,
        input:selectedInput.payload,prefix:selectedInput.prefix,image:ABSENT})
      .with("kind","import").with("physical",k.physical.with("method","replace").with("phase","")),
    g'=g.with("boundSources",g.boundSources.union(Set(k.selected)))
      .with("writesAfterFailure",g.writesAfterFailure.append(g.failed))}
  action RefusedImport = all {available,k.mode=="legacy",not(k.legacyValid and k.renderEqual),
    not(SKIP_IMPORT_CHECK),k'=k,g'=g}
  // A complete kernel image is opaque here. Only the store's authority and
  // commit contract are checked; dispatch/controls are not shadow-executed.
  // Create is a distinct public operation, not an ordinary live update. The
  // fault changes only its mode guard; it never bypasses a lease or fence.
  val createMode = k.mode=="absent" or (CREATE_OVER_IMAGE and Set("live","corrupt","deleted").contains(k.mode))
  action StageCreate = all {available,outsideImport,createMode,
    k'=k.with("stage",{kind:"live",revision:1,payload:Set(2),active:Set(2)})
      .with("kind","create").with("physical",k.physical.with("method","replace").with("phase","")),
    g'=g.with("writesAfterFailure",g.writesAfterFailure.append(g.failed))}
  // Refusal is observable even when fenced, but grants no write capability.
  action RefusedCreate = all {k.actor!=0,k.leases.contains(k.actor),k.kind=="",outsideImport,
    Set("live","corrupt","deleted","legacy","fenced").contains(k.mode),
    not(createMode),k'=k,g'=g}
  action StageWrite = all {
    available,outsideImport,Set("live","absent").contains(k.mode) or (WRITE_OVER_LEGACY and k.mode=="legacy"),k.memory.revision<5,
    k'=k.with("stage",{kind:"live",revision:k.memory.revision+1,payload:k.memory.payload.union(Set(k.memory.revision+2)),active:k.memory.active.union(Set(k.memory.revision+2))}).with("kind","write").with("physical",k.physical.with("method","replace").with("phase","")),
    g'=g.with("writesAfterFailure",g.writesAfterFailure.append(g.failed))}
  // Preservation changes active context, not the set of retained bytes.
  // The host edit has built the complete image before the store sees it.
  action stagePreserveWith(method:str):bool = all {
    available,outsideImport,k.mode=="live",k.memory.revision<5,k.memory.active.size()>0,
    k'=k.with("stage",{kind:"live",revision:k.memory.revision+1,
      payload:if(PRESERVE_AS_ERASE) Set() else k.memory.payload,active:Set()})
      .with("kind","preserve").with("physical",k.physical.with("method",method).with("phase","")),
    g'=g.with("preserveBase",k.memory)
      .with("writesAfterFailure",g.writesAfterFailure.append(g.failed))}
  action StagePreserve = stagePreserveWith("replace")
  action EmptyPreserve = all {available,outsideImport,k.mode=="live",k.memory.active.size()==0,k'=k,g'=g}
  action StageErase(delete:bool):bool = all {ALLOW_ERASE,
    available,k.mode=="live" or (ERASE_ABSENT and k.mode=="absent"),k.memory.revision<5,clean or ERASE_DIRTY,
    k'=k.with("stage",{kind:if(delete) "deleted" else "live",revision:k.memory.revision+1,payload:Set(),active:Set()})
      .with("kind",if(delete) "delete" else "clear").with("physical",k.physical.with("method",if(APPEND_ERASE) "append" else "replace").with("phase","")),
    g'=g.with("writesAfterFailure",g.writesAfterFailure.append(g.failed))}
  // Explicit deletion of unreadable history cannot import it. Install authority
  // first, but do not acknowledge erasure until cleanup completes. After a crash,
  // the ordinary repeated-delete path completes the same obligation.
  action StageBrokenDelete = all {ALLOW_ERASE,available,Set("legacy","corrupt").contains(k.mode),
    k'=k.with("stage",{kind:"deleted",revision:k.memory.revision+1,payload:Set(),active:Set()}).with("kind","delete-broken").with("physical",k.physical.with("method","replace").with("phase","")),
    g'=g.with("writesAfterFailure",g.writesAfterFailure.append(g.failed))}
  action NoWriteErase(delete:bool):bool = all {ALLOW_ERASE,available,k.mode=="absent" or (delete and k.mode=="deleted"),clean or EMPTY_DELETE_DIRTY,k'=k,
    g'=g.with("erases",g.erases.append({legacy:k.legacy,stableLegacy:k.stableLegacy,temporary:k.temporary,stableTemporary:k.stableTemporary}))}
  // A crash between temporary creation and replacement may leave these bytes.
  // Empty cleanup replacements need no payload-bearing temporary in this model.
  action WriteTemporary = all {k.kind!="",k.actor!=0,k.physical.method=="replace",
    k'=k.with("temporary",k.temporary.union(k.stage.payload)).with("stableTemporary",k.stableTemporary.union(k.stage.payload)),g'=g}
  // outcome 0: no replacement + error; 1: durable replacement + success;
  // 2: visible replacement + lost answer, which may survive or roll back on crash.
  action Commit(outcome:int):bool = {
    val saved=outcome!=0
    val installed=if(DROP_TOMBSTONE and k.kind=="delete") ABSENT else if(STALE_SNAPSHOT and k.disk.kind=="live") k.stage.with("payload",k.physical.visible.base.payload) else k.stage
    val nextMode=if(outcome==1) installed.kind else if(CONTINUE_FAILED) k.mode else "fenced"
    all {k.actor!=0,k.kind!="",k.physical.method=="replace",Set(0,1,2).contains(outcome),
      k'=k.with("call",if(k.kind=="import") k.call.with("image",installed)
          .with("open",outcome==1 or (EARLY_CLEANUP and outcome==2))
          .with("eligible",(outcome==1 and (k.call.complete or CLEAN_PREFIX))
            or (EARLY_CLEANUP and outcome==2) or (KEEP_ERROR_PERMIT and outcome!=1)) else k.call)
        .with("disk",if(saved) installed else k.disk).with("stable",if(outcome==1 and not(ACK_BEFORE_DURABLE)) installed else k.stable)
        .with("memory",if(outcome==1) installed else k.memory).with("mode",nextMode).with("kind","")
        .with("physical",{visible:if(saved) snapshot(installed) else k.physical.visible,
          durable:if(outcome==1 and not(ACK_BEFORE_DURABLE)) snapshot(installed) else k.physical.durable,method:"replace",phase:""}),
      g'=g.with("imageOrigins",if(saved) g.imageOrigins.append({operation:if(Set("create","import").contains(k.kind)) k.kind else "write",prior:k.disk.kind}) else g.imageOrigins)
        .with("firstWrites",if(saved and k.kind=="write" and k.disk.kind=="absent") g.firstWrites.append(k.legacy) else g.firstWrites)
        .with("eraseOrigins",if(saved and Set("clear","delete","delete-broken").contains(k.kind)) g.eraseOrigins.append(k.mode) else g.eraseOrigins)
        .with("failed",g.failed or outcome!=1)
        .with("commits",if(saved) g.commits.union(Set(installed)) else g.commits)
        .with("acknowledged",if(outcome==1) g.acknowledged.union(Set(k.stage)) else g.acknowledged)
        .with("deleted",g.deleted or (outcome==1 and Set("delete","delete-broken").contains(k.kind)))
        .with("erasedFiles",if(outcome==1 and Set("clear","delete","delete-broken").contains(k.kind)) g.erasedFiles.append(bytesIn(snapshot(installed))) else g.erasedFiles)
        .with("preserves",if(saved and k.kind=="preserve") g.preserves.append({expected:g.preserveBase,actual:installed}) else g.preserves)
        .with("snapshots",if(saved) g.snapshots.append({expected:k.stage,actual:installed}) else g.snapshots)
        .with("imports",if(saved and k.kind=="import") g.imports.append({checked:k.legacyValid,equal:k.renderEqual,source:k.call.input,image:k.stage.payload,prior:k.disk,sourceName:k.call.source,prefix:k.call.prefix,complete:k.call.complete}) else g.imports)
        .with("erases",if(saved and (Set("clear","delete").contains(k.kind) or (ACK_BROKEN_EARLY and k.kind=="delete-broken"))) g.erases.append({legacy:k.legacy,stableLegacy:k.stableLegacy,temporary:k.temporary,stableTemporary:k.stableTemporary}) else g.erases)}
  }
  // StageCompact represents a commit with an accepted summary, not a preparation request.
  action StageCompact = all {COMPACTION_CADENCE,k.mode=="live",k.slot==0,StageWrite}
  // The default profile uses two units per snapshot and one per frame.
  val appendOrdinary = COMPACTION_CADENCE or k.physical.visible.frames.length()<=TAIL_LIMIT or UNBOUNDED_TAIL
  action StageAppend(slot:int):bool = all {
    (slot==0 and k.slot==0) or (k.handles.contains(slot) and (slot==k.slot or OLD_SLOT_WRITES)),
    available,outsideImport,k.mode=="live",k.memory.revision<5,
    k'=k.with("stage",{kind:"live",revision:k.memory.revision+1,payload:k.memory.payload.union(Set(k.memory.revision+2)),active:k.memory.active.union(Set(k.memory.revision+2))})
      .with("kind","write").with("physical",k.physical.with("method",if(appendOrdinary) "append" else "replace").with("phase","")),
    g'=g.with("writesAfterFailure",g.writesAfterFailure.append(g.failed))
      .with("staleWrites",g.staleWrites.append(g.revoked.contains(slot)))
      .with("appendChoices",if(appendOrdinary) g.appendChoices.append(k.physical.visible.frames.length()) else g.appendChoices)}
  action WriteAppend(shape:str):bool = {
    val file=k.physical.visible.with("frames",k.physical.visible.frames.append(nextFrame(k.stage,shape)))
    val good=shape=="good"
    all {k.kind!="",k.physical.method=="append",k.physical.phase=="",Set("good","short","payload","prefix","zero").contains(shape),
      k'=k.with("physical",k.physical.with("visible",file).with("phase",if(good) "written" else ""))
        .with("disk",scan(file).image).with("mode",if(good) k.mode else "fenced").with("kind",if(good) k.kind else ""),
      g'=g.with("failed",g.failed or not(good))
        .with("preserves",if(good and k.kind=="preserve") g.preserves.append({expected:g.preserveBase,actual:scan(file).image}) else g.preserves)
        .with("imageOrigins",if(good) g.imageOrigins.append({operation:"write",prior:k.disk.kind}) else g.imageOrigins)}
  }
  // A flush error has an unknown outcome, never permission to reuse the handle.
  // A valid frame can survive even when the caller saw an error (Crash(true)).
  action FlushAppend(outcome:int):bool = all {k.kind!="",k.physical.method=="append",k.physical.phase=="written",Set(0,1).contains(outcome),
    k'=k.with("physical",k.physical.with("durable",if(outcome==1) k.physical.visible else k.physical.durable).with("phase",if(outcome==1) "synced" else ""))
      .with("stable",if(outcome==1) k.disk else k.stable).with("mode",if(outcome==1) k.mode else "fenced").with("kind",if(outcome==1) k.kind else ""),
    g'=g.with("failed",g.failed or outcome!=1).with("commits",if(outcome==1) g.commits.union(Set(k.disk)) else g.commits)}
  action AcknowledgeAppend = all {k.kind!="",k.physical.method=="append",k.physical.phase=="synced" or (APPEND_ACK_EARLY and k.physical.phase=="written"),
    k'=k.with("memory",k.disk).with("mode",k.disk.kind).with("kind","").with("physical",k.physical.with("phase","")),
    g'=g.with("acknowledged",g.acknowledged.union(Set(k.stage)))
      .with("erasedFiles",if(Set("clear","delete").contains(k.kind)) g.erasedFiles.append(bytesIn(k.physical.visible)) else g.erasedFiles)
      .with("deleted",g.deleted or k.kind=="delete")}
  // Cleanup can fail without fencing the authoritative store or failing open.
  // Only durable empty success may permit an erasing commit. A visible-only
  // outcome must remain dirty for that check, even if the current path is empty.
  action Cleanup(temporary:bool,outcome:int):bool = {
    val durable=outcome==1 and not(VOLATILE_CLEANUP)
    val emptied=not(RETRY_SOURCE_CLEANUP) and EMPTY_REPLACE_FAILED_UNLINK and outcome==1
    val removed=outcome==1 or (not(RETRY_SOURCE_CLEANUP) and outcome==2)
    val target=if(RETRY_SOURCE_CLEANUP or RETRY_SELECTED_SOURCE) k.selected
      else if(WRONG_SOURCE) (if(k.call.source==1) 2 else 1) else k.call.source
    val targetFile=k.sources.get(if(target==0) k.selected else target)
    val sourceAllowed=RETRY_SOURCE_CLEANUP or RETRY_SELECTED_SOURCE or k.call.eligible
    val earlyFailure=not(RETRY_SOURCE_CLEANUP) and k.actor!=0 and k.mode=="fenced"
      and k.call.eligible and (EARLY_CLEANUP or KEEP_ERROR_PERMIT)
    all {available or earlyFailure,k.kind=="",Set(0,1,2).contains(outcome),
      temporary or sourceAllowed,
      temporary or Set("live","deleted").contains(k.mode) or EARLY_CLEANUP or KEEP_ERROR_PERMIT,
      if(temporary) k.temporary.size()>0 else targetFile.exists,
      k'=if(temporary)
        k.with("temporary",if(outcome==1) Set() else k.temporary).with("stableTemporary",if(durable) Set() else k.stableTemporary)
        else withSources(k.with("call",k.call.with("eligible",REPEAT_IMPORT_CLEANUP and k.call.eligible)),k.sources.set(target,targetFile
          .with("exists",if(emptied) true else if(removed) false else targetFile.exists)
          .with("payload",if(removed) Set() else targetFile.payload)
          .with("stableExists",if(emptied) true else if(durable) false else targetFile.stableExists)
          .with("stablePayload",if(durable) Set() else targetFile.stablePayload))),
      g'=g.with("cleanup",if(temporary) g.cleanup else g.cleanup.append(k.stable))
        .with("sourceCleanupCalls",if(temporary) g.sourceCleanupCalls
          else g.sourceCleanupCalls.append({target:target,call:k.call,stable:k.stable}))}
  }
  // One uncertain source at most under the fixed import-once policy. The
  // independent boolean is physical recovery, not a model observation copied
  // into Rust. Open/Reload deliberately do not certify source namespaces:
  // external paths and Windows cannot promise that; earlier Unix certification
  // only removes behaviors from this over-approximation.
  val uncertainSources = k.sources.keys().filter(name=>{
    val file=k.sources.get(name); not(file.exists) and file.stableExists})
  action CrashWithSource(keepImage:bool,keepRemoval:bool):bool = all {k.actor!=0,k.crashes<3,
    k'=withSources(k,k.sources.keys().mapBy(name=>{val file=k.sources.get(name);
      if(keepRemoval and uncertainSources.contains(name))
        file.with("stableExists",false).with("stablePayload",Set())
      else file.with("exists",file.stableExists).with("payload",file.stablePayload)})).with("call",k.call.with("open",false).with("eligible",false)).with("disk",if(keepImage) k.disk else k.stable).with("stable",if(keepImage) k.disk else k.stable)
      .with("physical",physical(if(keepImage) k.physical.visible else k.physical.durable))
      .with("temporary",k.stableTemporary)
      .with("leases",Set()).with("actor",0).with("mode","down").with("kind","").with("crashes",k.crashes+1).with("slot",0).with("nextSlot",0).with("handles",Set()),g'=g.with("revoked",g.revoked.union(k.handles))}
  action Crash(keepImage:bool):bool = CrashWithSource(keepImage,false)
  action CrashKeepSourceRemoval(keepImage:bool):bool = all {
    not(RETRY_SOURCE_CLEANUP),uncertainSources.size()>0,CrashWithSource(keepImage,true)}
  action Idle = all {k'=k,g'=g}
  action step = {
    nondet sourceName=Set(1,2).oneOf()
    nondet actor=Set(1,2).oneOf()
    nondet choice=Set(false,true).oneOf()
    nondet outcome=Set(0,1,2).oneOf()
    // Keep the unbound append's zero in the recorded pick too: quint-connect
    // reads nondet picks, not the literal arguments of an action invocation.
    nondet slot=Set(0,1,2,3).oneOf()
    nondet shape=Set("good","short","payload","prefix","zero").oneOf()
    any {SelectSource(sourceName),EndImport,Release,Acquire(actor),RefusedAcquire(actor),Open,OpenFailure,Reload(outcome),Bind,DropBinding(slot),RefusedHandleWrite(slot),HandleWrite(slot),StageImport,RefusedImport,StageCreate,RefusedCreate,StageWrite,
      StagePreserve,EmptyPreserve,StageErase(choice),StageBrokenDelete,NoWriteErase(choice),StageCompact,StageAppend(slot),WriteAppend(shape),FlushAppend(outcome),AcknowledgeAppend,WriteTemporary,Commit(outcome),Cleanup(choice,outcome),Crash(choice),CrashKeepSourceRemoval(choice),Idle}
  }
  // Every observed installation, including a lost reply, retains its origin.
  // Existing initial images have no claimed creation provenance.
  val NoCreateOverExistingImage = g.imageOrigins.indices().forall(i=>
    g.imageOrigins[i].operation!="create" or g.imageOrigins[i].prior=="absent")
  val OneLease = k.leases.size()<=1
  val CleanupHasAuthority = g.cleanup.indices().forall(n=>Set("live","deleted").contains(g.cleanup[n].kind))
  val CheckedImport = g.imports.indices().forall(n=>{val i=g.imports[n]; i.checked and i.equal and i.image==(if(i.complete) i.source else i.prefix) and i.prior.kind=="absent"})
  val NoWriteAfterFailure = g.writesAfterFailure.indices().forall(n=>not(g.writesAfterFailure[n])) and g.staleWrites.indices().forall(n=>not(g.staleWrites[n]))
  val NoEraseBeforeCleanup = g.erases.indices().forall(n=>{val e=g.erases[n]; e.legacy.size()==0 and e.stableLegacy.size()==0 and e.temporary.size()==0 and e.stableTemporary.size()==0})
  val NoResurrection = (not(g.deleted) or k.disk.kind=="deleted") and
    (k.mode!="legacy" or k.disk.kind=="absent") and
    (k.mode!="live" or k.disk.kind=="live")
  val AckIsCommitted = g.acknowledged.subseteq(g.commits) and g.acknowledged.forall(image=>k.stable.revision>=image.revision)
  val NoFirstWriteOverLegacy = g.firstWrites.indices().forall(n=>g.firstWrites[n].size()==0)
  val NoImageForAbsentErase = g.eraseOrigins.indices().forall(n=>g.eraseOrigins[n]!="absent")
  val AvailableIsDurable = not(available) or (k.stable==k.disk and k.physical.durable==k.physical.visible)
  val PrefixReadCorrect = g.reads.indices().forall(n=>g.reads[n].actual==g.reads[n].expected)
  val ErasedBytesGone = g.erasedFiles.indices().forall(n=>g.erasedFiles[n].size()==0)
  val BoundedTailChoice = COMPACTION_CADENCE or g.appendChoices.indices().forall(n=>g.appendChoices[n]<=TAIL_LIMIT)
  val PhysicalImagesAgree = k.disk==scan(k.physical.visible).image and k.stable==scan(k.physical.durable).image
  val SnapshotImageCorrect = g.snapshots.indices().forall(n=>g.snapshots[n].actual==g.snapshots[n].expected)
  // Observed installations, including a lost reply, contain the entire prior
  // payload and no active context. This checks the result, not an action guard.
  val PreserveInstalledWhole = g.preserves.indices().forall(i=>
    g.preserves[i].actual.payload==g.preserves[i].expected.payload and g.preserves[i].actual.active.size()==0)
  val ActivePayloadExists = k.disk.active.subseteq(k.disk.payload) and k.stable.active.subseteq(k.stable.payload)
  val SourceRemovalMatchesImport = RETRY_SOURCE_CLEANUP or
    g.sourceCleanupCalls.indices().forall(n=>{val r=g.sourceCleanupCalls[n];r.target==r.call.source})
  val SourceRemovalInCall = RETRY_SOURCE_CLEANUP or
    g.sourceCleanupCalls.indices().forall(n=>{val r=g.sourceCleanupCalls[n];
      r.call.open and r.call.complete and r.call.checked and r.call.equal and
      r.call.image==r.stable and r.stable.kind=="live" and r.stable.payload==r.call.input})
  val UnboundSourcesIntact = RETRY_SOURCE_CLEANUP or k.sources.keys().forall(name=>{
    val f=k.sources.get(name)
    g.boundSources.contains(name) or (f.exists==f.initialExists and f.stableExists==f.initialExists and
      f.payload==f.initialPayload and f.stablePayload==f.initialPayload)})
  val RetainedSourcesUnchanged = RETRY_SOURCE_CLEANUP or k.sources.keys().forall(name=>{
    val f=k.sources.get(name)
    (not(f.exists) or f.payload==f.initialPayload) and
    (not(f.stableExists) or f.stablePayload==f.initialPayload)})
  val ImportCleanupOnce = RETRY_SOURCE_CLEANUP or g.sourceCleanupCalls.indices().forall(i=>
    g.sourceCleanupCalls.indices().forall(j=>i==j or g.sourceCleanupCalls[i].call.id!=g.sourceCleanupCalls[j].call.id))
  // Protocol domain: an existing source contains at least one abstract byte.
  // Zero-byte file classification is a host/native parser fixture, below this
  // abstraction; this equality makes that exclusion explicit and checked.
  val SourcePresenceMatchesPayload = k.sources.keys().forall(name=>{
    val f=k.sources.get(name)
    f.exists==(f.payload.size()>0) and f.stableExists==(f.stablePayload.size()>0)})
  val SourceProjection = k.legacy==selectedInput.payload and k.stableLegacy==selectedInput.stablePayload
  val Safe = NoCreateOverExistingImage and RetainedSourcesUnchanged and SourcePresenceMatchesPayload and ImportCleanupOnce and SourceProjection and SourceRemovalMatchesImport and SourceRemovalInCall and UnboundSourcesIntact and PreserveInstalledWhole and ActivePayloadExists and SnapshotImageCorrect and PrefixReadCorrect and ErasedBytesGone and BoundedTailChoice and PhysicalImagesAgree and AvailableIsDurable and NoFirstWriteOverLegacy and NoImageForAbsentErase and OneLease and CleanupHasAuthority and CheckedImport and NoWriteAfterFailure and NoEraseBeforeCleanup and NoResurrection and AckIsCommitted

  // Retry count is bounded by the trace length, never by repository policy.
  run createAbsentTest = initAbsent.then(Acquire(1)).then(Open).then(StageCreate).then(Commit(1))
    .expect(Safe and k.mode=="live" and g.imageOrigins==[{operation:"create",prior:"absent"}])
  run createReadyRefusedTest = initLiveDirty.then(Acquire(1)).then(Open).then(RefusedCreate)
    .expect(Safe and k.disk==LIVE and k.kind=="")
  run createReadyStageRefusedTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageCreate).fail()
  run createInvalidRefusedTest = initCorrupt.then(Acquire(1)).then(Open).then(RefusedCreate)
    .expect(Safe and k.disk==CORRUPT and k.kind=="")
  run createInvalidStageRefusedTest = initCorrupt.then(Acquire(1)).then(Open).then(StageCreate).fail()
  run createDeletedRefusedTest = initDeletedDirty.then(Acquire(1)).then(Open).then(RefusedCreate)
    .expect(Safe and k.disk==DELETED and k.kind=="")
  run createDeletedStageRefusedTest = initDeletedDirty.then(Acquire(1)).then(Open).then(StageCreate).fail()
  run createLegacyRefusedTest = init.then(Acquire(1)).then(Open).then(RefusedCreate)
    .expect(Safe and k.mode=="legacy" and k.disk==ABSENT and k.kind=="")
  run createLegacyStageRefusedTest = init.then(Acquire(1)).then(Open).then(StageCreate).fail()
  run createFencedRefusedTest = initAbsent.then(Acquire(1)).then(Open).then(StageCreate).then(Commit(0)).then(RefusedCreate)
    .expect(Safe and k.mode=="fenced" and k.disk==ABSENT and k.kind=="")
  run createFencedStageRefusedTest = initAbsent.then(Acquire(1)).then(Open).then(StageCreate).then(Commit(0)).then(StageCreate).fail()

  run fifthImportRetryTest = init.then(Acquire(1)).then(Open)
    .then(StageImport).then(Commit(0)).then(Reload(1))
    .then(StageImport).then(Commit(0)).then(Reload(1))
    .then(StageImport).then(Commit(0)).then(Reload(1))
    .then(StageImport).then(Commit(0)).then(Reload(1))
    .then(StageImport).expect(k.call.id==5 and k.kind=="import" and Safe)

  run preserveReopenTest = initLiveDirty.then(Acquire(1)).then(Open).then(StagePreserve).then(Commit(1))
    .then(Crash(false)).then(Acquire(2)).then(Open)
    .expect(Safe and k.memory.payload==LIVE.payload and k.memory.active.size()==0)
  run preserveLostReplyOldTest = initLiveDirty.then(Acquire(1)).then(Open).then(StagePreserve).then(Commit(2))
    .then(Crash(false)).then(Acquire(2)).then(Open).expect(Safe and k.memory==LIVE)
  run preserveLostReplyNewTest = initLiveDirty.then(Acquire(1)).then(Open).then(StagePreserve).then(Commit(2))
    .then(Crash(true)).then(Acquire(2)).then(Open)
    .expect(Safe and k.memory.payload==LIVE.payload and k.memory.active.size()==0)
  run emptyPreserveNoWriteTest = initPreserved.then(Acquire(1)).then(Open).then(EmptyPreserve).then(EmptyPreserve)
    .expect(Safe and k.memory==PRESERVED and g.commits==Set(PRESERVED))
  run preservedAppendKeepsArchiveTest = initPreserved.then(Acquire(1)).then(Open).then(StageAppend(0))
    .then(WriteAppend("good")).then(FlushAppend(1)).then(AcknowledgeAppend)
    .expect(Safe and k.memory.payload==Set(1,3,4) and k.memory.active==Set(4))
  run erasePreservedBytesTest = initPreserved.then(Acquire(1)).then(Open).then(StageErase(false)).then(Commit(1))
    .expect(Safe and k.memory.payload.size()==0 and bytesIn(k.physical.durable).size()==0)
  run deletePreservedBytesTest = initPreserved.then(Acquire(1)).then(Open).then(StageErase(true)).then(Commit(1))
    .expect(Safe and k.memory.kind=="deleted" and bytesIn(k.physical.durable).size()==0)

  run staleAppendHandleRefusedTest = initLiveDirty.then(Acquire(1)).then(Open).then(Bind).then(Reload(1))
    .then(Bind).then(StageAppend(1)).fail()
  run freshAppendHandleAfterReloadTest = initLiveDirty.then(Acquire(1)).then(Open).then(Bind).then(Reload(1))
    .then(Bind).then(DropBinding(1)).then(StageAppend(2)).then(WriteAppend("good")).then(FlushAppend(1))
    .then(AcknowledgeAppend).expect(Safe and k.memory==SECOND and k.slot==2)
  run tornWriteFencesTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageAppend(0)).then(WriteAppend("short"))
    .expect(k.mode=="fenced" and g.failed).then(StageAppend(0)).fail()
  run absentCannotAppendTest = initAbsent.then(Acquire(1)).then(Open).then(StageAppend(0)).fail()
  run deletedCannotAppendTest = initDeletedDirty.then(Acquire(1)).then(Open).then(StageAppend(0)).fail()
  run legacyCannotAppendTest = init.then(Acquire(1)).then(Open).then(StageAppend(0)).fail()
  run gapRefusedTest = initGap.then(Acquire(1)).then(Open).expect(Safe and k.mode=="corrupt")
  run checksummedInvalidFinalRefusedTest = initInvalidFinal.then(Acquire(1)).then(Open).expect(Safe and k.mode=="corrupt")
  run lostSnapshotAnswerKeepsPrefixTest = initSynced.then(AcknowledgeAppend).then(StageWrite).then(Commit(2))
    .then(Crash(true)).then(Acquire(2)).then(Open).expect(Safe and k.memory==THIRD)
  run appendAckRestartTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageAppend(0)).then(WriteAppend("good"))
    .then(FlushAppend(1)).then(AcknowledgeAppend).then(Crash(false)).then(Acquire(2)).then(Open)
    .expect(Safe and k.memory==SECOND and k.physical.visible.frames.length()==1)
  run appendBeforeFlushOldTest = initWritten.then(Crash(false)).then(Acquire(2)).then(Open).expect(Safe and k.memory==LIVE)
  run appendBeforeFlushNewTest = initWritten.then(Crash(true)).then(Acquire(2)).then(Open).expect(Safe and k.memory==SECOND)
  run appendSyncBeforeAckTest = initSynced.then(Crash(false)).then(Acquire(2)).then(Open).expect(Safe and k.memory==SECOND)
  run appendSyncFailureTest = initWritten.then(FlushAppend(0)).expect(Safe and k.mode=="fenced").then(StageAppend(0)).fail()
  run appendFailedThenCertifiedTest = initWritten.then(FlushAppend(0)).then(Reload(1)).then(Crash(false))
    .then(Acquire(2)).then(Open).expect(Safe and k.memory==SECOND)
  run shortTailTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageAppend(0)).then(WriteAppend("short"))
    .then(Crash(true)).then(Acquire(2)).then(Open).expect(Safe and k.memory==LIVE and k.physical.visible.frames.length()==0)
  run fullLengthTornTailTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageAppend(0)).then(WriteAppend("payload"))
    .then(Crash(true)).then(Acquire(2)).then(Open).expect(Safe and k.memory==LIVE)
  run oldBytesRandomLengthTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageAppend(0)).then(WriteAppend("prefix"))
    .then(Crash(true)).then(Acquire(2)).then(Open).expect(Safe and k.memory==LIVE)
  run zeroTailTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageAppend(0)).then(WriteAppend("zero"))
    .then(Reload(1)).expect(Safe and k.memory==LIVE and k.physical.visible.frames.length()==0)
  run interiorDamageRefusedTest = initInteriorDamage.then(Acquire(1)).then(Open).expect(Safe and k.mode=="corrupt" and k.legacy==Set(1))
  run damagedDeleteTest = initInteriorDamage.then(Acquire(1)).then(Open).then(StageBrokenDelete).then(Commit(1))
    .then(Cleanup(false,1)).expect(Safe and k.mode=="deleted")
  run thresholdSnapshotTest = {
    action staged = initTailLarge.then(Acquire(1)).then(Open).then(StageAppend(0))
    if(COMPACTION_CADENCE) staged.expect(Safe and k.physical.method=="append")
    else staged.expect(k.physical.method=="replace").then(Commit(1)).expect(Safe and k.memory.revision==5 and k.physical.visible.frames.length()==0)
  }
  run snapshotKeepsAppendTest = initSynced.then(AcknowledgeAppend).then(StageWrite).then(Commit(1))
    .then(Crash(false)).then(Acquire(2)).then(Open).expect(Safe and k.memory==THIRD and k.physical.visible.frames.length()==0)
  run eraseDropsAppendedBytesTest = initSynced.then(AcknowledgeAppend).then(StageErase(false)).then(Commit(1))
    .then(Crash(false)).then(Acquire(2)).then(Open).expect(Safe and bytesIn(k.physical.visible).size()==0)
  run eraseLargeTailTest = initTailLarge.then(Acquire(1)).then(Open).then(StageErase(false)).then(Commit(1))
    .then(Crash(false)).then(Acquire(2)).then(Open).expect(Safe and k.memory.revision==5 and bytesIn(k.physical.visible).size()==0)
  run deleteLargeTailTest = initTailLarge.then(Acquire(1)).then(Open).then(StageErase(true)).then(Commit(1))
    .then(Crash(false)).then(Acquire(2)).then(Open).expect(Safe and k.mode=="deleted" and bytesIn(k.physical.visible).size()==0)
  run openCertificationFailureTest = initLiveDirty.then(Acquire(1)).then(OpenFailure).then(Cleanup(false,1)).fail()
  run writtenSeedReachableTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageAppend(0)).then(WriteAppend("good"))
    .expect(k.disk==SECOND and k.stable==LIVE and k.physical.phase=="written")
  run syncedSeedReachableTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageAppend(0)).then(WriteAppend("good")).then(FlushAppend(1))
    .expect(k.disk==SECOND and k.stable==SECOND and k.physical.phase=="synced")
  run largeTailSeedReachableTest = initLiveDirty.then(Acquire(1)).then(Open)
    .then(StageAppend(0)).then(WriteAppend("good")).then(FlushAppend(1)).then(AcknowledgeAppend)
    .then(StageAppend(0)).then(WriteAppend("good")).then(FlushAppend(1)).then(AcknowledgeAppend)
    .then(StageAppend(0)).then(WriteAppend("good")).then(FlushAppend(1)).then(AcknowledgeAppend)
    .expect(k.disk==FOURTH and k.physical.visible.frames.length()==3)
  run failedReloadWriteTest = initLiveDirty.then(Acquire(1)).then(Open).then(Bind).then(HandleWrite(1)).then(Commit(0))
    .then(Reload(1)).then(RefusedHandleWrite(1)).then(Bind).then(DropBinding(1)).then(HandleWrite(2)).then(Commit(1))
    .expect(Safe and k.mode=="live" and k.slot==2 and k.leases==Set(1))
  run failedReloadDeleteTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageWrite).then(Commit(0))
    .then(Reload(1)).then(Cleanup(false,1)).then(Cleanup(true,1)).then(StageErase(true)).then(Commit(1))
    .expect(Safe and k.mode=="deleted" and k.leases==Set(1))
  run ambiguousReloadKeepsVisibleImageTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageWrite).then(Commit(2))
    .then(Reload(1)).expect(Safe and k.memory==k.disk and k.memory.revision==2 and k.stable==k.disk)
  run stagedReloadRefusedTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageWrite).then(Reload(1)).fail()
  run readyReloadRevokesHandleTest = initLiveDirty.then(Acquire(1)).then(Open).then(Bind).then(Reload(1))
    .then(RefusedHandleWrite(1)).expect(Safe and k.leases==Set(1))
  run importLostAnswerReloadCleanupCrashTest = init.then(Acquire(1)).then(Open).then(StageImport).then(Commit(2))
    .then(Reload(1)).then(Cleanup(false,1)).then(Crash(false)).then(Acquire(2)).then(Open)
    .expect(Safe and k.memory==LIVE and k.legacy.size()==0)
  run reloadSyncFailureStaysFencedTest = init.then(Acquire(1)).then(Open).then(StageImport).then(Commit(2))
    .then(Reload(0)).expect(Safe and k.mode=="fenced" and k.stable==ABSENT and k.legacy==Set(1))
    .then(Reload(1)).expect(Safe and k.memory==LIVE)
  run readyReloadSyncFailureFencesTest = initLiveDirty.then(Acquire(1)).then(Open).then(Bind).then(Reload(0))
    .expect(Safe and k.mode=="fenced").then(HandleWrite(1)).fail()
  run importThenCleanupTest = init.then(Acquire(1)).then(Open).then(StageImport).then(Commit(1))
    .then(Cleanup(false,1)).then(Crash(false)).then(Acquire(2)).then(Open)
    .expect(Safe and k.memory==LIVE and k.legacy.size()==0)
  run crashBeforeImportTest = init.then(Acquire(1)).then(Open).then(StageImport).then(WriteTemporary).then(Crash(false))
    .then(Acquire(2)).then(Open).expect(Safe and k.mode=="legacy" and k.legacy==Set(1))
  run cleanupFailureDoesNotFailOpenTest = initLiveDirty.then(Acquire(1)).then(Open).then(Cleanup(false,0))
    .then(StageWrite).then(Commit(1)).expect(Safe and k.mode=="live" and k.legacy==Set(1))
  run eraseRequiresBothCleanupsTest = initLiveDirty.then(Acquire(1)).then(Open).then(Cleanup(false,1)).then(StageErase(true)).fail()
  run erasedCrashTest = initLiveDirty.then(Acquire(1)).then(Open).then(Cleanup(false,1)).then(Cleanup(true,1))
    .then(StageErase(true)).then(WriteTemporary).then(Commit(1)).then(Crash(false)).then(Acquire(2)).then(Open)
    .expect(Safe and k.mode=="deleted" and k.legacy.size()==0 and k.temporary.size()==0)
  run cleanupBeforeEraseCrashTest = initLiveDirty.then(Acquire(1)).then(Open).then(Cleanup(false,1)).then(Cleanup(true,1))
    .then(Crash(false)).then(Acquire(2)).then(Open).expect(Safe and k.memory==LIVE)
  run invalidImportTest = initInvalidLegacy.then(Acquire(1)).then(Open).then(RefusedImport).expect(Safe and k.disk==ABSENT and k.legacy==Set(1))
  run unequalImportTest = initUnequalImport.then(Acquire(1)).then(Open).then(RefusedImport).expect(Safe and k.disk==ABSENT and k.legacy==Set(1))
  run corruptWinsTest = initCorrupt.then(Acquire(1)).then(Open).expect(Safe and k.mode=="corrupt" and k.legacy==Set(1))
  run failedCommitFencesTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageWrite).then(Commit(0)).then(StageWrite).fail()
  run ambiguousCommitOldTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageWrite).then(Commit(2)).then(Crash(false))
    .then(Acquire(2)).then(Open).expect(Safe and k.memory==LIVE)
  run ambiguousCommitNewTest = initLiveDirty.then(Acquire(1)).then(Open).then(StageWrite).then(Commit(2)).then(Crash(true))
    .then(Acquire(2)).then(Open).expect(Safe and k.memory.revision==2)
  run absentDeleteTest = initAbsent.then(Acquire(1)).then(Open).then(NoWriteErase(true)).expect(Safe and k.disk==ABSENT and g.commits.size()==0)
  run absentDeleteWithUncommittedTempTest = initAbsent.then(Acquire(1)).then(Open).then(StageWrite).then(WriteTemporary)
    .then(Crash(false)).then(Acquire(2)).then(Open).then(Cleanup(true,1)).then(NoWriteErase(true))
    .expect(Safe and k.disk==ABSENT and k.temporary.size()==0 and g.commits.size()==0)
  run dirtyAbsentDeleteRefusedTest = initAbsent.then(Acquire(1)).then(Open).then(StageWrite).then(WriteTemporary)
    .then(Crash(false)).then(Acquire(2)).then(Open).then(NoWriteErase(true)).fail()
  run clearAbsentTest = initAbsent.then(Acquire(1)).then(Open).then(NoWriteErase(false))
    .expect(Safe and k.disk==ABSENT and g.commits.size()==0)
  run repeatDeleteTest = initDeletedDirty.then(Acquire(1)).then(Open).then(Cleanup(false,1)).then(Cleanup(true,1))
    .then(NoWriteErase(true)).then(NoWriteErase(true)).expect(Safe and k.disk==DELETED and g.commits==Set(DELETED))
  run invalidLegacyDeleteTest = initInvalidLegacy.then(Acquire(1)).then(Open).then(RefusedImport).then(StageBrokenDelete)
    .then(Commit(1)).then(Cleanup(false,1)).then(NoWriteErase(true)).expect(Safe and k.disk.kind=="deleted" and k.legacy.size()==0)
  run corruptDeleteTest = initCorrupt.then(Acquire(1)).then(Open).then(StageBrokenDelete).then(Commit(1))
    .then(Cleanup(false,1)).then(NoWriteErase(true)).expect(Safe and k.disk.kind=="deleted" and k.legacy.size()==0)
  run brokenDeleteCrashBeforeCleanupTest = initInvalidLegacy.then(Acquire(1)).then(Open).then(StageBrokenDelete).then(Commit(1))
    .then(Crash(false)).then(Acquire(2)).then(Open).expect(g.erases.length()==0 and k.mode=="deleted")
    .then(Cleanup(false,1)).then(NoWriteErase(true)).expect(Safe and k.legacy.size()==0)
  run firstWriteRefusesLegacyTest = init.then(Acquire(1)).then(Open).then(StageWrite).fail()
  run absentEraseDoesNotStageTest = initAbsent.then(Acquire(1)).then(Open).then(StageErase(false)).fail()
  run secondLeaseTest = init.then(Acquire(1)).then(RefusedAcquire(2)).expect(Safe and k.leases==Set(1))
}
