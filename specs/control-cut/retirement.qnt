module retirement_protocol {
  const fault:str
  type Slot = {kind:str, phase:str, stale:bool, dirty:bool, signal:bool, polledSignal:bool, entered:bool, drops:int, decisions:int, paused:bool}
  var f:Slot
  pure def fresh(k:str):Slot = {kind:k,phase:"reserved",stale:false,dirty:false,signal:false,polledSignal:false,entered:false,drops:0,decisions:0,paused:false}
  action initWith(k:str):bool = f'=fresh(k)
  action init = {nondet k=Set("auth","model").oneOf(); initWith(k)}
  def open = Set("reserved","live").contains(f.phase)
  action Change(c:str):bool = all {open,f'=f.with("dirty",true)
    .with("stale",f.stale or c=="Cancel" or (f.kind=="auth" and Set("Steer","Policy").contains(c)))
    .with("paused",if(c=="Pause") true else if(c=="Resume") false else f.paused)}
  pure def removed(s:Slot):Slot = s.with("phase","retired").with("drops",if(s.entered) 1 else 0)
  // The refresh prunes authorization. It only signals a model. Polling consumes that signal.
  action Refresh = {val seen=f.with("dirty",false)
    all {open,f.dirty,f'=if(not(f.stale)) seen else if(f.kind=="model") seen.with("signal",true)
      else if(fault=="leak") seen else removed(seen).with("decisions",if(fault=="deny") 1 else 0)}}
  action Poll = all {open,not(f.dirty),f'=(if(f.signal and fault!="ignore") removed(f) else f.with("phase","live").with("entered",true)).with("polledSignal",f.signal)}
  // A live stream can wait forever. This step needs a real answer from the host.
  action Answer = all {f.phase=="live",not(f.stale),f'=f.with("phase","done").with("drops",1).with("decisions",if(f.kind=="auth") 1 else 0)}
  action Drop = all {open,f'=removed(f)}
  action step = {nondet c=Set("Pause","Resume","Steer","Cancel","Policy","FollowUp","Observation").oneOf();any {Change(c),Refresh,Poll,Answer,Drop,f'=f}}
  val Pruned = not(f.stale and not(f.dirty) and open) or (f.kind=="model" and f.signal)
  val NoDenial = f.decisions==0 or (f.kind=="auth" and f.phase=="done")
  val Accounting = f.drops==(if(f.entered and not(open)) 1 else 0)
  val CancelWinsPoll = not(f.polledSignal) or f.phase=="retired"
  val Safe = Pruned and NoDenial and Accounting and CancelWinsPoll
  run beforePollTest = initWith("auth").then(Change("Steer")).then(Refresh).expect(not(f.entered) and f.phase=="retired" and Safe)
  run hungAuthTest = initWith("auth").then(Poll).then(Change("Pause")).then(Refresh).then(Change("Resume")).then(Refresh)
    .expect(f.phase=="live" and not(f.stale)).then(Change("Policy")).then(Refresh).expect(Safe and f.drops==1 and f.decisions==0)
  run hungModelTest = initWith("model").then(Poll).then(Change("Steer")).then(Refresh).expect(f.phase=="live" and not(f.signal))
    .then(Change("Cancel")).then(Refresh).expect(f.signal and f.drops==0).then(Poll).expect(Safe and f.drops==1)
  run cancelBeforeModelTest = initWith("model").then(Change("Cancel")).then(Refresh).then(Poll).expect(f.phase=="retired" and not(f.entered))
}
module retirement { import retirement_protocol(fault="none").* }
module retirement_leak { import retirement_protocol(fault="leak").*
  run badTest = initWith("auth").then(Poll).then(Change("Steer")).then(Refresh).expect(not(Pruned)) }
module retirement_deny { import retirement_protocol(fault="deny").*
  run badTest = initWith("auth").then(Change("Cancel")).then(Refresh).expect(not(NoDenial)) }
module retirement_ignore { import retirement_protocol(fault="ignore").*
  run badTest = initWith("model").then(Change("Cancel")).then(Refresh).then(Poll).expect(not(CancelWinsPoll)) }
