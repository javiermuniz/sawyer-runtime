module control_cut_matrix {
  import cut_rules.* from "./cut"
  pure val phases = ["pending", "authorizing", "waiting", "prepared", "reserved", "done", "uncertain"]
  pure val kinds = ["Steer", "Cancel", "Pause", "Resume", "FollowUp", "Observation"]
  type View = {phase:str, epoch:int, reserved:int, sibling:bool, cause:str, events:int, paused:bool, cancelled:bool}
  pure val initial: View = {phase:"pending", epoch:0, reserved:0, sibling:false, cause:"none", events:0, paused:false, cancelled:false}
  var observed: View
  var kind: str
  var taken: {tag:str, value:{index:int}}
  action mark(tag:str, n:int):bool = taken'={tag:tag,value:{index:n}}
  action init = all {observed'=initial,kind'="none",mark("init",0)}
  action Setup(n:int):bool = {
    val p=phases[(n/6)%7]
    val sibling=n>=42
    all {kind'=kinds[n%6], observed'=initial.with("phase",p).with("sibling",sibling)
      .with("reserved",(if(sibling) 1 else 0)+(if(unreserved.contains(p)) 0 else 1)),mark("Setup",n)}
  }
  action Admit = {
    val skip=cuts(kind,observed.phase)
    all {kind'=kind, observed'=observed.with("phase",if(skip) "skipped" else observed.phase)
      .with("cause",if(skip) kind else "none").with("events",if(skip) 1 else 0)
      .with("epoch",if(Set("Steer","Cancel").contains(kind)) 1 else 0)
      .with("paused",kind=="Pause").with("cancelled",kind=="Cancel"), mark("Admit",0)}
  }
  run matrixTest = init.then(84.reps(i=>Setup(i).then(Admit)))
}
