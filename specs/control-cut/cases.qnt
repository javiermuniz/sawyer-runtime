module control_cut_cases {
  import cut_rules.* from "./cut"
  var v:{requests:int,calls:List[str],skips:List[str],errors:List[bool],paired:List[str],paused:bool,cancelled:bool,reserved:int,owned:bool}
  var taken:{tag:str,value:{arg:str}}
  var fixture:str
  var input:str
  var barrier:str
  action mark(s:str,a:str):bool = taken'={tag:s,value:{arg:a}}
  action init(s:str):bool = all {v'={requests:0,calls:[],skips:[],errors:[],paired:[],paused:false,cancelled:false,reserved:0,owned:true},fixture'=s,input'="none",barrier'="none",mark("init",s)}
  action Pending = all {v'=v.with("requests",1),fixture'=fixture,input'=input,barrier'=barrier,mark("Pending","")}
  action Reserve = all {v.requests==1,v'=v.with("reserved",1),fixture'=fixture,input'=input,barrier'=barrier,mark("Reserve","")}
  action Admit(c:str):bool = all {v.requests==1,v'=v.with("paused",if(c=="Resume") false else c=="Pause" or v.paused).with("cancelled",v.cancelled or c=="Cancel"),input'=c,fixture'=fixture,barrier'=if(barrier=="none" and cuts(c,"pending")) c else barrier,mark("Admit",c)}
  action Hold = all {v.paused,v'=v,fixture'=fixture,input'=input,barrier'=barrier,mark("Hold","")}
  action Finish = {
    val aborted=v.cancelled and v.reserved==0
    val mixed=Set("mixed","budget","uncertain").contains(fixture)
    val code=if(aborted) "" else if(fixture=="truncated") "truncated" else if(fixture=="invalid") "preflight_arguments" else if(fixture=="unknown") "preflight_unknown_tool" else if(fixture=="check") "preflight_check" else if(fixture=="deny") "policy_denied" else if(fixture=="budget") "budget" else if(cuts(barrier,"pending")) (if(barrier=="Cancel") "control_cancel" else "control_steer") else ""
    val executes=not(aborted) and (mixed or code=="")
    all {v.owned,not(v.paused),v'=v.with("requests",if(v.cancelled or fixture=="budget") 1 else if(input=="FollowUp") 3 else 2)
      .with("owned",false).with("calls",if(executes) ["call"] else []).with("reserved",if(executes) 1 else 0)
      .with("skips",if(code=="") [] else [code]).with("errors",if(code=="") [] else [not(Set("control_steer","control_cancel").contains(code))])
      .with("paired",if(aborted or fixture=="uncertain") [] else if(mixed) ["call","second"] else ["call"]),mark("Finish",""),fixture'=fixture,input'=input,barrier'=barrier}
  }
  run cancelModelTest = init("normal").then(Pending).then(Admit("Cancel")).then(Finish)
  run pauseResumeTest = init("normal").then(Pending).then(Admit("Pause")).then(Hold).then(Admit("Resume")).then(Finish)
  run observationTest = init("normal").then(Pending).then(Admit("Observation")).then(Finish)
  run followUpTest = init("normal").then(Pending).then(Admit("FollowUp")).then(Finish)
  run mixedSteerTest = init("mixed").then(Pending).then(Reserve).then(Admit("Steer")).then(Finish)
  run firstBarrierTest = init("mixed").then(Pending).then(Reserve).then(Admit("Steer")).then(Admit("Cancel")).then(Finish)
  run cancelFirstTest = init("mixed").then(Pending).then(Reserve).then(Admit("Cancel")).then(Admit("Steer")).then(Finish)
  run unknownTerminalTest = init("uncertain").then(Pending).then(Reserve).then(Admit("Cancel")).then(Finish)
  run mixedCancelTest = init("mixed").then(Pending).then(Reserve).then(Admit("Cancel")).then(Finish)
  run unknownToolTest = init("unknown").then(Pending).then(Finish)
  run invalidParamsTest = init("invalid").then(Pending).then(Finish)
  run truncatedTest = init("truncated").then(Pending).then(Admit("Steer")).then(Finish)
  run checkTest = init("check").then(Pending).then(Finish)
  run policyTest = init("deny").then(Pending).then(Finish)
  run budgetTest = init("budget").then(Pending).then(Finish)
}
