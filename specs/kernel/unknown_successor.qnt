// Exact projection/archive part of start_successor. lane.qnt owns admission,
// owner fencing, wake and the fresh-message guard; effects/scheduling import
// the reachable closed mixed batch. No external tool is executed by projection.
//
// One call of the batch made a nested call (nested.qnt). A nested call has
// an effect of its own, so the archive keeps the dispatch of each nested call
// with an unknown result. A nested call gives no entry of the transcript.
// The result message of its parent call names it, with its end: the
// successor writes the list of the nested calls with the message, as the
// commit of a pair does in nested.qnt.
module unknown_successor_protocol {
  const PAIR_ONLY_UNKNOWN: bool
  const ARCHIVE_AS_DONE: bool
  const REPEAT_PROJECTION: bool
  const REPLAY_ARCHIVED: bool
  const ALLOW_OLD_MESSAGE: bool
  const EARLY_PROJECTION: bool
  const DROP_NESTED: bool // the archive reads the calls of the model only
  const DROP_LIST: bool // only the commit of a pair writes the list of the nested calls of a result
  type Tool = {call:int,state:str,dispatch:int,value:int}
  // One nested call in the result message of its parent call. end: "done",
  // "suppressed", or "uncertain" for a result that is not known.
  type Listed = {call:int,end:str}
  // nested: for the result of a call, the list of its nested calls.
  type Entry = {kind:str,id:int,value:int,nested:List[Listed]}
  type Record = {call:int,dispatch:int,reason:int,state:str}
  type Control = {id:int,sequence:int,kind:str}
  type Image = {runId:int,closed:bool,closeSequence:int,controls:List[Control],
    tools:List[Tool],nested:List[Tool],archive:List[Record],transcript:List[Entry],model:bool,nextTool:str}
  type State = {disk:Image,memory:Image,alive:bool,fenced:bool,owned:bool,reopens:int}
  type Ghost = {successors:List[bool],dispatches:List[int],contexts:List[List[Entry]],receipts:Set[int]}
  pure val BATCH:List[Tool] = [{call:1,state:"done",dispatch:101,value:7},
    {call:2,state:"uncertain",dispatch:102,value:9},{call:3,state:"not-run",dispatch:0,value:0}]
  pure val EXPECTED_RESULTS:List[Entry] = [{kind:"real",id:1,value:7,nested:[]},
    {kind:"unknown",id:2,value:-1,nested:[{call:21,end:"uncertain"}]},{kind:"not-run",id:3,value:-2,nested:[]}]
  pure val UNKNOWN:Record = {call:2,dispatch:102,reason:9,state:"uncertain"}
  // Call 2 made the nested call 2.1, with the dispatch 103. The result of
  // that nested call is not known, and thus the result of call 2 is not known.
  pure val NESTED:List[Tool] = [{call:21,state:"uncertain",dispatch:103,value:5}]
  pure val UNKNOWN_NESTED:Record = {call:21,dispatch:103,reason:5,state:"uncertain"}
  pure val PRIOR:Record = {call:0,dispatch:77,reason:8,state:"uncertain"}
  pure val EMPTY:Image = {runId:1,closed:true,closeSequence:2,
    controls:[{id:1,sequence:1,kind:"message"},{id:2,sequence:2,kind:"cancel"}],
    tools:BATCH,nested:NESTED,archive:[PRIOR],transcript:[{kind:"batch",id:0,value:0,nested:[]}],model:false,nextTool:"absent"}
  var k:State
  var g:Ghost
  action init = all {k'={disk:EMPTY,memory:EMPTY,alive:true,fenced:false,owned:true,reopens:0},
    g'={successors:[],dispatches:[77,101,102,103],contexts:[],receipts:Set()}}
  def available:bool = k.alive and not(k.fenced)
  pure def lateMessage(d:Image):bool = d.controls.indices().exists(i=>{
    val c=d.controls[i]
    c.kind=="message" and c.sequence>d.closeSequence})
  // The nested calls of call `id`, in their order, with the end of each
  // one. The nested call 21 is the call 2.1: the first one of call 2.
  pure def listed(id:int,nested:List[Tool]):List[Listed] = nested.select(t=>t.call/10==id)
    .foldl([], (out,t)=>out.append({call:t.call,
      end:if(Set("done","uncertain").contains(t.state)) t.state else "suppressed"}))
  // The result message of a call. The old rule wrote the list only in the
  // commit of a pair, so the message of a successor had no list.
  pure def result(t:Tool,nested:List[Tool]):Entry = {
    val list=if(DROP_LIST) [] else listed(t.call,nested)
    if(t.state=="done") {kind:"real",id:t.call,value:t.value,nested:list}
    else if(t.state=="uncertain") {kind:"unknown",id:t.call,value:-1,nested:list}
    else {kind:"not-run",id:t.call,value:-2,nested:list}
  }
  pure def archive(t:Tool):Record = {call:t.call,dispatch:t.dispatch,reason:t.value,
    state:if(ARCHIVE_AS_DONE) "done" else "uncertain"}
  // One real Runtime transaction. 0 leaves disk unchanged, 1 succeeds,
  // 2 commits but the answer is lost and the handle fences until reopen.
  action transact(candidate:Image,outcome:int,kind:str,id:int):bool = {
    val changed=candidate!=k.memory
    val saved=changed and outcome!=0
    val ok=not(changed) or outcome==1
    all {available,Set(0,1,2).contains(outcome),
      k'=k.with("disk",if(saved) candidate else k.disk).with("memory",if(ok) candidate else k.memory)
        .with("fenced",not(ok)),
      g'=g.with("successors",if(saved and kind=="successor") g.successors.append(lateMessage(k.disk)) else g.successors)
        .with("contexts",if(saved and kind=="model") g.contexts.append(candidate.transcript) else g.contexts)
        .with("dispatches",if(saved and kind=="reserve") g.dispatches.append(if(REPLAY_ARCHIVED) 102 else 201) else g.dispatches)
        .with("receipts",if(ok and kind=="admit") g.receipts.union(Set(id)) else g.receipts)}
  }
  action Admit(id:int,outcome:int):bool = {
    val found=k.memory.controls.indices().exists(i=>k.memory.controls[i].id==id)
    val control={id:id,sequence:k.memory.controls.length()+1,kind:"message"}
    all {Set(1,3).contains(id),
      transact(if(found) k.memory else k.memory.with("controls",k.memory.controls.append(control)),outcome,"admit",id)}
  }
  // Same guard as lane_chat: closed + pending message + no running tools + a
  // newly admitted message after the close. Budget policy permits a fresh run.
  action Successor(outcome:int):bool = {
    val repeat=REPEAT_PROJECTION and k.memory.runId==2 and k.reopens>0
    val tools=if(repeat) BATCH else k.memory.tools
    val selected=if(PAIR_ONLY_UNKNOWN) tools.select(t=>t.state=="uncertain") else tools
    val nested=if(repeat) NESTED else k.memory.nested
    val projected=selected.foldl([], (out,t)=>out.append(result(t,nested)))
    // The calls of the model come first, and then the nested calls.
    val unknown=tools.select(t=>t.state=="uncertain")
      .concat(if(DROP_NESTED) [] else nested.select(t=>t.state=="uncertain"))
    val records=unknown.foldl([], (out,t)=>out.append(archive(t)))
    val candidate=k.memory.with("runId",k.memory.runId+1).with("closed",false).with("tools",[]).with("nested",[])
      .with("archive",k.memory.archive.concat(records)).with("transcript",k.memory.transcript.concat(projected))
    all {k.owned,k.memory.runId<3,(k.memory.closed or repeat),
      lateMessage(k.memory) or ALLOW_OLD_MESSAGE,
      transact(candidate,outcome,"successor",0)}
  }
  // An implementation must also refuse transitions forbidden by the model.
  action TrySuccessor = all {available,k.owned,k.memory.closed,
    not(lateMessage(k.memory) or ALLOW_OLD_MESSAGE),k'=k,g'=g}
  action ProjectWithoutSuccessor(outcome:int):bool = all {EARLY_PROJECTION,k.memory.runId==1,
    transact(k.memory.with("transcript",k.memory.transcript.concat(EXPECTED_RESULTS)),outcome,"early",0)}
  // The real request_model call applies accepted controls after the results.
  // Both modeled messages are Steer; priority among message kinds lives in lane.
  action RequestModel(outcome:int):bool = {
    val messages=k.memory.controls.select(c=>c.kind=="message").foldl([], (out,c)=>out.append({kind:"message",id:c.id,value:0,nested:[]}))
    all {k.owned,not(k.memory.closed),k.memory.runId>1,not(k.memory.model),
      transact(k.memory.with("model",true).with("nextTool","model").with("transcript",k.memory.transcript.concat(messages)),outcome,"model",0)}
  }
  // One production call per step of the next round. The archived dispatch
  // must never be emitted by reserve_call as the execution identity of this call.
  action ModelAnswer(outcome:int):bool = all {k.owned,k.memory.nextTool=="model",
    transact(k.memory.with("nextTool","pending"),outcome,"model-answer",0)}
  action AuthorizeNext(outcome:int):bool = all {k.owned,k.memory.nextTool=="pending",
    transact(k.memory.with("nextTool","authorizing"),outcome,"authorization-intent",0)}
  action GrantNext(outcome:int):bool = all {k.owned,k.memory.nextTool=="authorizing",
    transact(k.memory.with("nextTool","prepared"),outcome,"authorization-answer",0)}
  action ReserveNext(outcome:int):bool = all {k.owned,k.memory.nextTool=="prepared",
    transact(k.memory.with("nextTool","reserved"),outcome,"reserve",0)}
  action Crash = all {k.alive,k'=k.with("alive",false),g'=g}
  action Reopen = {
    val recovered=if(Set("authorizing","prepared").contains(k.disk.nextTool)) k.disk.with("nextTool","pending")
      else if(k.disk.nextTool=="model") k.disk.with("nextTool","abandoned")
      else if(k.disk.nextTool=="reserved") k.disk.with("nextTool","uncertain") else k.disk
    all {not(k.alive) or k.fenced,k.reopens<3,
      k'=k.with("disk",recovered).with("memory",recovered).with("alive",true).with("fenced",false).with("owned",false).with("reopens",k.reopens+1),g'=g}
  }
  // Ownership is an explicit persisted call, separate from open/recovery.
  // All ordinary callbacks are disabled after recovery resets their state.
  action Claim(outcome:int):bool = all {available,not(k.owned),Set(0,1,2).contains(outcome),
    k'=k.with("owned",outcome==1).with("fenced",outcome!=1),g'=g}
  // A callback with the retired attempt has no effect. Retry/budget behavior
  // beyond this interrupted request is the effects.qnt contract.
  action LateModelAnswer = all {available,k.memory.nextTool=="abandoned",k'=k,g'=g}
  action Idle = all {k'=k,g'=g}
  action step = {
    nondet outcome=Set(0,1,2).oneOf()
    nondet id=Set(1,3).oneOf()
    any {Admit(id,outcome),Successor(outcome),TrySuccessor,ProjectWithoutSuccessor(outcome),RequestModel(outcome),ModelAnswer(outcome),AuthorizeNext(outcome),GrantNext(outcome),ReserveNext(outcome),Crash,Reopen,Claim(outcome),LateModelAnswer,Idle}
  }
  pure def results(d:Image):List[Entry] = d.transcript.select(e=>Set("real","unknown","not-run").contains(e.kind))
  val ProjectionMatchesBatch = k.disk.runId==1 or results(k.disk)==EXPECTED_RESULTS
  val NoProjectionWithoutSuccessor = k.disk.runId!=1 or results(k.disk).length()==0
  val ArchiveExactOnce = k.disk.archive==(if(k.disk.runId==1) [PRIOR] else [PRIOR,UNKNOWN,UNKNOWN_NESTED])
  // The result message of a call names each nested call of that call, with
  // its end. This reads the batch of the closed round: the successor removes
  // the nested records, and the list stays in the message.
  val ResultListsNested = results(k.disk).indices().forall(i=>
    results(k.disk)[i].nested==listed(results(k.disk)[i].id,NESTED))
  val ResultsBeforeMessages = k.disk.transcript.indices().forall(i=>
    k.disk.transcript[i].kind!="message" or (i>=4 and k.disk.transcript.slice(1,4)==EXPECTED_RESULTS))
  val FreshAdmissionBeforeSuccessor = g.successors.indices().forall(i=>g.successors[i])
  val NeverRedispatchUnknown = Set(77,102,103).forall(archived=>g.dispatches.select(op=>op==archived).length()==1)
  val ReceiptSurvives = g.receipts.forall(id=>k.disk.controls.indices().exists(i=>k.disk.controls[i].id==id))
  val Safe = ProjectionMatchesBatch and NoProjectionWithoutSuccessor and ArchiveExactOnce
    and ResultsBeforeMessages and FreshAdmissionBeforeSuccessor and NeverRedispatchUnknown and ReceiptSurvives
    and ResultListsNested

  run abandonedRequestTest = init.then(Admit(3,1)).then(Successor(1)).then(RequestModel(1))
    .then(Crash).then(Reopen).then(LateModelAnswer)
    .expect(Safe and k.memory.nextTool=="abandoned")
  run mixedBatchTest = init.then(Admit(3,1)).then(Successor(1)).then(RequestModel(1))
    .expect(ProjectionMatchesBatch==not(PAIR_ONLY_UNKNOWN) and ArchiveExactOnce==not(ARCHIVE_AS_DONE))
  run archiveUnknownTest = init.then(Admit(3,1)).then(Successor(1))
    .expect(ArchiveExactOnce==not(ARCHIVE_AS_DONE))
  // The successor archives the nested call with an unknown result, and it
  // removes the nested records of the old round.
  run nestedArchiveTest = init.then(Admit(3,1)).then(Successor(1))
    .expect(ArchiveExactOnce==not(DROP_NESTED) and k.disk.nested.length()==0
      and k.disk.archive.select(r=>r.dispatch==103).length()==(if(DROP_NESTED) 0 else 1))
  // The result message of the call with an unknown result names its nested
  // call, with an unknown end. The list stays after the nested records, and
  // after a restart.
  run nestedListTest = init.then(Admit(3,1)).then(Successor(1))
    .expect(ResultListsNested==not(DROP_LIST) and k.disk.nested.length()==0
      and (results(k.disk)[1].nested==[{call:21,end:"uncertain"}])==not(DROP_LIST))
    .then(Crash).then(Reopen).then(Claim(1)).then(RequestModel(1))
    .expect(ResultListsNested==not(DROP_LIST) and results(k.disk).length()==3)
  run oldMessageTest = init.then(Admit(1,1)).then(if(ALLOW_OLD_MESSAGE) Successor(1) else TrySuccessor)
    .expect(FreshAdmissionBeforeSuccessor==not(ALLOW_OLD_MESSAGE))
  run lostAnswerTest = init.then(Admit(3,1)).then(Successor(2)).then(Reopen).then(Claim(1))
    .then(if(REPEAT_PROJECTION) Successor(1) else RequestModel(1))
    .expect(ArchiveExactOnce==not(REPEAT_PROJECTION) and ProjectionMatchesBatch==not(REPEAT_PROJECTION))
  run replayTest = init.then(Admit(3,1)).then(Successor(1)).then(RequestModel(1)).then(ModelAnswer(1)).then(AuthorizeNext(1)).then(GrantNext(1)).then(ReserveNext(1))
    .expect(NeverRedispatchUnknown==not(REPLAY_ARCHIVED))
  run earlyProjectionTest = init.then(if(EARLY_PROJECTION) ProjectWithoutSuccessor(1) else Idle)
    .expect(NoProjectionWithoutSuccessor==not(EARLY_PROJECTION))
  run ackThenTwoRestartsTest = init.then(Admit(3,1)).then(Crash).then(Reopen).then(Claim(1)).then(Successor(1))
    .then(Crash).then(Reopen).then(Claim(1)).then(RequestModel(1))
    .expect(Safe and k.disk.archive==[PRIOR,UNKNOWN,UNKNOWN_NESTED] and g.contexts.length()==1)
  run failedCommitTest = init.then(Admit(3,1)).then(Successor(0)).then(Reopen)
    .expect(Safe and k.disk.runId==1 and k.disk.archive==[PRIOR])
    .then(Claim(1)).then(Successor(1)).then(RequestModel(1)).expect(Safe)

  // Seed states for the bounded checks and for the replay on the real code.
  // ReserveNext is 7 steps from `init`, and the restart after it is 9 steps
  // from `init`. A bounded check of 5 steps from `init` does not reach them.
  // A check from a seed does. The seed tests below show that real actions
  // reach each seed.
  pure def live(d:Image):State = {disk:d,memory:d,alive:true,fenced:false,owned:true,reopens:0}
  // After the successor: run 2 is open, and the archive has the unknown calls.
  pure val SUCCEEDED:Image = EMPTY.with("runId",2).with("closed",false).with("tools",[]).with("nested",[])
    .with("controls",EMPTY.controls.append({id:3,sequence:3,kind:"message"}))
    .with("archive",[PRIOR,UNKNOWN,UNKNOWN_NESTED]).with("transcript",EMPTY.transcript.concat(EXPECTED_RESULTS))
  pure val SUCCEEDED_GHOST:Ghost = {successors:[true],dispatches:[77,101,102,103],contexts:[],receipts:Set(3)}
  action initSucceeded = all {k'=live(SUCCEEDED),g'=SUCCEEDED_GHOST}
  // After the answer of the model: the call of the next round is pending.
  pure val ANSWERED:Image = SUCCEEDED.with("model",true).with("nextTool","pending")
    .with("transcript",SUCCEEDED.transcript.concat([{kind:"message",id:1,value:0,nested:[]},{kind:"message",id:3,value:0,nested:[]}]))
  pure val ANSWERED_GHOST:Ghost = SUCCEEDED_GHOST.with("contexts",[ANSWERED.transcript])
  action initAnswered = all {k'=live(ANSWERED),g'=ANSWERED_GHOST}
  // After the grant: the next step can reserve the call.
  pure val PREPARED:Image = ANSWERED.with("nextTool","prepared")
  action initPrepared = all {k'=live(PREPARED),g'=ANSWERED_GHOST}
  run succeededSeedTest = init.then(Admit(3,1)).then(Successor(1))
    .expect(k==live(SUCCEEDED) and g==SUCCEEDED_GHOST and Safe)
  run answeredSeedTest = init.then(Admit(3,1)).then(Successor(1)).then(RequestModel(1)).then(ModelAnswer(1))
    .expect(k==live(ANSWERED) and g==ANSWERED_GHOST and Safe)
  run preparedSeedTest = init.then(Admit(3,1)).then(Successor(1)).then(RequestModel(1)).then(ModelAnswer(1))
    .then(AuthorizeNext(1)).then(GrantNext(1))
    .expect(k==live(PREPARED) and g==ANSWERED_GHOST and Safe)
  // The reservation gets a new dispatch. A restart after it makes the result
  // of the call unknown, and the call does not get a second dispatch.
  run reserveRestartTest = initPrepared.then(ReserveNext(1)).then(Crash).then(Reopen).then(Claim(1))
    .expect(Safe and k.disk.nextTool=="uncertain" and g.dispatches==[77,101,102,103,201])
  // The answer to the reservation is lost. The reopen finds the reservation on the disk.
  run reserveLostAnswerTest = initPrepared.then(ReserveNext(2)).then(Reopen)
    .expect(Safe and k.disk.nextTool=="uncertain" and g.dispatches==[77,101,102,103,201])
  // A restart before the reservation returns the call to the pending state.
  // The call gets a new authorization, and then one dispatch.
  run grantRestartTest = initAnswered.then(AuthorizeNext(1)).then(GrantNext(1)).then(Crash).then(Reopen)
    .expect(Safe and k.disk.nextTool=="pending")
    .then(Claim(1)).then(AuthorizeNext(1)).then(GrantNext(1)).then(ReserveNext(1))
    .expect(Safe and g.dispatches==[77,101,102,103,201])
}
module unknown_successor_fixed { import unknown_successor_protocol(PAIR_ONLY_UNKNOWN=false,ARCHIVE_AS_DONE=false,REPEAT_PROJECTION=false,REPLAY_ARCHIVED=false,ALLOW_OLD_MESSAGE=false,EARLY_PROJECTION=false,DROP_NESTED=false,DROP_LIST=false).* }
module unknown_successor_only_unknown { import unknown_successor_protocol(PAIR_ONLY_UNKNOWN=true,ARCHIVE_AS_DONE=false,REPEAT_PROJECTION=false,REPLAY_ARCHIVED=false,ALLOW_OLD_MESSAGE=false,EARLY_PROJECTION=false,DROP_NESTED=false,DROP_LIST=false).* }
module unknown_successor_done_archive { import unknown_successor_protocol(PAIR_ONLY_UNKNOWN=false,ARCHIVE_AS_DONE=true,REPEAT_PROJECTION=false,REPLAY_ARCHIVED=false,ALLOW_OLD_MESSAGE=false,EARLY_PROJECTION=false,DROP_NESTED=false,DROP_LIST=false).* }
module unknown_successor_twice { import unknown_successor_protocol(PAIR_ONLY_UNKNOWN=false,ARCHIVE_AS_DONE=false,REPEAT_PROJECTION=true,REPLAY_ARCHIVED=false,ALLOW_OLD_MESSAGE=false,EARLY_PROJECTION=false,DROP_NESTED=false,DROP_LIST=false).* }
module unknown_successor_replay { import unknown_successor_protocol(PAIR_ONLY_UNKNOWN=false,ARCHIVE_AS_DONE=false,REPEAT_PROJECTION=false,REPLAY_ARCHIVED=true,ALLOW_OLD_MESSAGE=false,EARLY_PROJECTION=false,DROP_NESTED=false,DROP_LIST=false).* }
module unknown_successor_old_message { import unknown_successor_protocol(PAIR_ONLY_UNKNOWN=false,ARCHIVE_AS_DONE=false,REPEAT_PROJECTION=false,REPLAY_ARCHIVED=false,ALLOW_OLD_MESSAGE=true,EARLY_PROJECTION=false,DROP_NESTED=false,DROP_LIST=false).* }
module unknown_successor_early_projection { import unknown_successor_protocol(PAIR_ONLY_UNKNOWN=false,ARCHIVE_AS_DONE=false,REPEAT_PROJECTION=false,REPLAY_ARCHIVED=false,ALLOW_OLD_MESSAGE=false,EARLY_PROJECTION=true,DROP_NESTED=false,DROP_LIST=false).* }
module unknown_successor_drop_nested { import unknown_successor_protocol(PAIR_ONLY_UNKNOWN=false,ARCHIVE_AS_DONE=false,REPEAT_PROJECTION=false,REPLAY_ARCHIVED=false,ALLOW_OLD_MESSAGE=false,EARLY_PROJECTION=false,DROP_NESTED=true,DROP_LIST=false).* }
