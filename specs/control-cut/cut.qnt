module cut_rules {
  pure val controls = Set("Steer", "Cancel", "Pause", "Resume", "FollowUp", "Observation")
  pure val unreserved = Set("pending", "authorizing", "waiting", "prepared")
  pure def cuts(c: str, phase: str): bool = Set("Steer", "Cancel").contains(c) and unreserved.contains(phase)
  pure val errors = Set("Budget", "Truncated", "InvalidArguments", "PolicyDenied", "UnknownTool", "InvalidParameters", "CheckFailed", "AuthorizationUnavailable", "Legacy")
}
module cut_protocol {
  import cut_rules.*
  const fault: str
  pure val ids = Set(0, 1)
  type Cell = {phase:str, cause:str, reserved:bool, invoked:bool, starts:int, skips:int, surface:str, error:bool, rendered:bool}
  pure val empty:Cell = {phase:"model", cause:"none", reserved:false, invoked:false, starts:0, skips:0, surface:"none", error:false, rendered:false}
  type Data = {calls:List[Cell], control:str, paused:bool, cancelled:bool, terminal:bool, unknownLimit:int, admissions:int, mail:bool, follow:bool, released:bool, followApplied:bool, observed:bool, finishing:bool, lastRequest:bool, at:List[str], live:bool, paired:bool, applied:bool, nextRequest:bool}
  var d:Data
  pure def update(s:Data,i:int,t:Cell):Data = s.with("calls", s.calls.replaceAt(i,t))
  pure val initial:Data = {calls:[empty,empty],control:"none",paused:false,cancelled:false,terminal:false,unknownLimit:2,admissions:0,mail:false,follow:false,released:false,followApplied:false,observed:false,finishing:false,lastRequest:false,at:["none","none"],live:true,paired:false,applied:false,nextRequest:false}
  action init = d'=initial
  action Admit(c:str):bool = {
    val first=d.control=="none" and Set("Steer","Cancel").contains(c)
    all {d.live,not(d.terminal),d.admissions<3,not(d.paired),d'=d.with("admissions",d.admissions+1)
      .with("control",if(first) c else d.control).with("at",if(first) [d.calls[0].phase,d.calls[1].phase] else d.at)
      .with("mail",d.mail or c=="Observation").with("follow",d.follow or c=="FollowUp")
      .with("cancelled",d.cancelled or c=="Cancel").with("paused",if(c=="Pause") true else if(c=="Resume") false else d.paused)}
  }
  pure def answered(c:str):Cell = empty.with("cause",c).with("phase",if(c=="none") "pending" else "suppressed")
  action AnswerWith(a:str,b:str):bool = all {d.live,not(d.terminal),d.calls[0].phase=="model",d'=d.with("calls",[answered(a),answered(b)])}
  action Answer = AnswerWith("none","none")
  // The interruption branch groups ModelFailed and ResolveStream. A completed answer can win the race instead.
  action CancelModel = all {d.live,not(d.terminal),d.cancelled,d.calls[0].phase=="model",d'=d.with("terminal",true)}
  def reservationCount = ids.filter(i=>d.calls[i].reserved).size()
  def noUnknown = ids.forall(i=>d.calls[i].phase!="uncertain")
  action TerminalCancel = all {d.live,not(d.terminal),d.cancelled,ids.forall(i=>Set("done","suppressed","uncertain").contains(d.calls[i].phase)),
    d.paired or not(noUnknown),d'=d.with("terminal",true)}
  action Move(i:int,src:str,dst:str):bool = all {d.live,d.calls[i].phase==src,not(cuts(d.control,src)),src!="pending" or (not(d.paused) and noUnknown),d'=update(d,i,d.calls[i].with("phase",dst))}
  action Reserve(i:int):bool = all {d.live,d.calls[i].phase=="prepared",not(cuts(d.control,"prepared")) or fault=="late",not(d.paused),noUnknown,
    i==0 or d.calls[0].reserved or d.calls[0].phase=="suppressed",d'=update(d,i,d.calls[i].with("phase","reserved").with("reserved",true))}
  action Invoke(i:int):bool = all {d.live,d.calls[i].phase=="reserved",d'=update(d,i,d.calls[i].with("phase","running").with("invoked",true).with("starts",1))}
  action Settle(i:int,phase:str):bool = all {d.live,d.calls[i].phase=="running",d'=update(d,i,d.calls[i].with("phase",phase)).with("unknownLimit",if(phase=="uncertain" and noUnknown) reservationCount else d.unknownLimit)}
  action Suppress(i:int):bool = all {d.live,cuts(d.control,d.calls[i].phase),d'=update(d,i,d.calls[i].with("phase","suppressed").with("cause",d.control))}
  action Reject(i:int,c:str):bool = all {d.live,errors.contains(c),not(cuts(d.control,d.calls[i].phase)),
    if(c=="Budget") d.calls[i].phase=="prepared" and not(d.paused) else if(Set("Truncated","InvalidArguments","Legacy").contains(c)) false else Set("authorizing","waiting").contains(d.calls[i].phase),
    d'=update(d,i,d.calls[i].with("phase","suppressed").with("cause",c))}
  action Pair = all {d.live,not(d.paired),ids.forall(i=>Set("done","suppressed").contains(d.calls[i].phase)),d'=d.with("paired",true)}
  action Render(i:int):bool = all {d.live,not(d.calls[i].rendered) or fault=="duplicate",Set("done","suppressed").contains(d.calls[i].phase),i==0 or d.calls[0].rendered or (d.terminal and d.calls[0].phase=="uncertain"),
    d'=update(d,i,d.calls[i].with("rendered",true).with("surface",d.calls[i].cause).with("error",errors.contains(d.calls[i].cause) or fault=="error").with("skips",d.calls[i].skips + (if(d.calls[i].phase=="suppressed" and fault!="lost") 1 else 0)).with("starts",if(fault=="fake") 1 else d.calls[i].starts))}
  // A release represents explicit owner authority. An ordinary admission does not release a follow-up.
  action Release = all {d.live,not(d.terminal),d.follow,not(d.applied),not(d.released),d'=d.with("released",true)}
  def contextReady = d.live and d.paired and not(d.paused) and not(d.cancelled) and ids.forall(i=>d.calls[i].cause!="Budget")
  action Apply = all {contextReady,not(d.applied),d'=d.with("applied",true).with("observed",d.mail).with("followApplied",d.follow and d.released)}
  action StopAnswer = all {d.nextRequest,not(d.finishing),d.live,d'=d.with("finishing",true)}
  action FollowRequest = all {contextReady,d.finishing,d.follow,not(d.followApplied),d'=d.with("lastRequest",true).with("followApplied",true)}
  action Request = all {contextReady,not(d.nextRequest),d.applied or fault=="order",ids.forall(i=>d.calls[i].rendered),d'=d.with("nextRequest",true)}
  // The mixed witness reaches this image after both settlements.
  pure val settled = initial.with("calls",[empty.with("phase","done").with("reserved",true).with("invoked",true).with("starts",1),answered("Steer")])
    .with("control","Steer").with("admissions",1).with("at",["reserved","pending"])
  action initSettled = d'=settled
  // Assume a live consumer, released effects, and no further admission or failure.
  action drain = if(not(d.paired)) Pair else if(not(d.calls[0].rendered)) Render(0) else if(not(d.calls[1].rendered)) Render(1)
    else if(not(d.applied)) Apply else if(not(d.nextRequest)) Request else d'=d
  run releasedDrainTest = initSettled.then(drain).then(drain).then(drain).then(drain).then(drain).expect(d.nextRequest and d.calls[1].skips==1)
  action Drop = all {d.live,d'=d.with("live",false)}
  action step = {
    nondet i=ids.oneOf()
    nondet c=controls.oneOf()
    nondet err=errors.oneOf()
    any {Admit(c),Answer,AnswerWith("Truncated","Truncated"),AnswerWith("InvalidArguments","none"),CancelModel,TerminalCancel,Move(i,"pending","authorizing"),Move(i,"authorizing","waiting"),Move(i,"waiting","prepared"),Move(i,"authorizing","prepared"),Reserve(i),Invoke(i),Settle(i,"done"),Settle(i,"uncertain"),Suppress(i),Reject(i,err),Pair,Render(i),Release,Apply,Request,StopAnswer,FollowRequest,Drop,d'=d}
  }
  val NoLate = ids.forall(i=>not(d.calls[i].reserved and (cuts(d.control,d.at[i]) or (d.at[i]=="model" and cuts(d.control,"pending")))))
  val NoFake = ids.forall(i=>{val t=d.calls[i]; t.starts<=1 and (t.starts==0 or t.reserved) and (t.skips==0 or (t.phase=="suppressed" and not(t.reserved)))})
  val Once = ids.forall(i=>{val t=d.calls[i]; t.skips<=1 and (not(t.rendered and t.phase=="suppressed") or t.skips==1)})
  val Ordered = (not(d.nextRequest) or d.applied) and (not(d.calls[1].rendered) or d.calls[0].rendered or (d.terminal and d.calls[0].phase=="uncertain"))
  val InputOrder = (not(d.nextRequest and d.mail) or d.observed) and (not(d.followApplied) or d.released or d.lastRequest)
  val Typed = ids.forall(i=>{val t=d.calls[i]; not(t.rendered) or (t.surface==t.cause and t.error==errors.contains(t.cause))})
  val Safe = NoLate and NoFake and Once and Ordered and InputOrder and Typed and reservationCount<=d.unknownLimit
  run cancelModelTest = init.then(Admit("Cancel")).then(CancelModel).expect(d.terminal and d.calls[0].phase=="model")
  run cancelAnswerWinsTest = init.then(Admit("Cancel")).then(AnswerWith("InvalidArguments","none")).then(Suppress(1)).then(Pair).then(TerminalCancel).then(Render(0)).then(Render(1)).expect(Safe and d.calls[0].error and not(d.calls[1].error))
  run terminalUnknownSkipTest = init.then(Answer).then(Move(0,"pending","authorizing")).then(Move(0,"authorizing","prepared")).then(Reserve(0)).then(Invoke(0)).then(Settle(0,"uncertain")).then(Admit("Cancel")).then(Suppress(1)).then(TerminalCancel).then(Render(1)).expect(Safe and not(d.paired) and d.calls[1].skips==1)
  run terminalUnknownDoneTest = init.then(Answer).then(Move(0,"pending","authorizing")).then(Move(0,"authorizing","prepared")).then(Reserve(0)).then(Move(1,"pending","authorizing")).then(Move(1,"authorizing","prepared")).then(Reserve(1)).then(Invoke(1)).then(Settle(1,"done")).then(Invoke(0)).then(Settle(0,"uncertain")).then(Admit("Cancel")).then(TerminalCancel).then(Render(1)).expect(Safe and not(d.paired) and d.calls[1].rendered)
  run pausedGrantTest = init.then(Answer).then(Move(0,"pending","authorizing")).then(Admit("Pause")).then(Move(0,"authorizing","prepared")).then(Admit("Resume")).then(Reserve(0)).expect(d.calls[0].reserved)
  run staleDefectTest = init.then(Admit("Steer")).then(AnswerWith("InvalidArguments","none")).then(Admit("Cancel")).then(Suppress(1)).expect(d.calls[0].cause=="InvalidArguments" and d.calls[1].cause=="Steer")
  run ordinaryInputTest = init.then(Admit("Observation")).then(Admit("FollowUp")).then(AnswerWith("InvalidArguments","InvalidArguments"))
    .then(Pair).then(Render(0)).then(Render(1)).then(Apply).then(Request).expect(d.observed and not(d.followApplied))
    .then(StopAnswer).then(FollowRequest).expect(Safe and d.followApplied)
  run releasedInputTest = init.then(Admit("FollowUp")).then(Release).then(AnswerWith("InvalidArguments","InvalidArguments"))
    .then(Pair).then(Render(0)).then(Render(1)).then(Apply).then(Request).expect(Safe and d.followApplied and not(d.finishing))
  run mixedTest = init.then(Answer).then(Move(0,"pending","authorizing")).then(Move(0,"authorizing","prepared")).then(Reserve(0)).then(Admit("Steer")).then(Suppress(1)).then(Invoke(0)).then(Settle(0,"done")).expect(d==settled).then(Pair).then(Render(0)).then(Render(1)).then(Apply).then(Request).expect(Safe and d.calls[0].invoked and d.calls[1].skips==1 and d.nextRequest)
  run dropTest = init.then(Admit("Steer")).then(Answer).then(Suppress(0)).then(Drop).expect(not(d.live) and d.calls[0].skips==0)
}
module control_cut { import cut_protocol(fault="none").* }
module late_cut { import cut_protocol(fault="late").*
  run badTest = init.then(Answer).then(Move(0,"pending","authorizing")).then(Move(0,"authorizing","prepared")).then(Admit("Steer")).then(Reserve(0)).expect(not(NoLate)) }
module fake_cut { import cut_protocol(fault="fake").*
  run badTest = init.then(Admit("Steer")).then(Answer).then(Suppress(0)).then(Render(0)).expect(not(NoFake)) }
module duplicate_cut { import cut_protocol(fault="duplicate").*
  run badTest = init.then(Answer).then(Admit("Cancel")).then(Suppress(0)).then(Render(0)).then(Render(0)).expect(not(Once)) }
module lost_cut { import cut_protocol(fault="lost").*
  run badTest = init.then(Admit("Steer")).then(Answer).then(Suppress(0)).then(Render(0)).expect(not(Once)) }
module error_cut { import cut_protocol(fault="error").*
  run badTest = init.then(Admit("Steer")).then(Answer).then(Suppress(0)).then(Render(0)).expect(not(Typed)) }
module ordered_cut { import cut_protocol(fault="order").*
  run badTest = init.then(Admit("Steer")).then(Answer).then(Suppress(0)).then(Suppress(1)).then(Pair).then(Render(0)).then(Render(1)).then(Request).expect(not(Ordered)) }
