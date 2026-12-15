module control_cut_trace {
  import cut_rules.* from "./cut"
  var observed:{requests:int,reserved:int,calls:int,skipped:int,accepted:bool,applied:bool,owned:bool}
  var taken:{tag:str,value:{unused:bool}}
  action mark(s:str):bool = taken'={tag:s,value:{unused:false}}
  action init = all {observed'={requests:0,reserved:0,calls:0,skipped:0,accepted:false,applied:false,owned:true},mark("init")}
  action Pending = all {observed.requests==0,observed'=observed.with("requests",1),mark("Pending")}
  action Reserve = all {observed.requests==1,not(observed.accepted),observed'=observed.with("reserved",1),mark("Reserve")}
  action Steer = all {observed.requests==1,not(observed.accepted),observed'=observed.with("accepted",true),mark("Steer")}
  action Finish = {val skip=cuts("Steer",if(observed.reserved==1) "reserved" else "pending")
    all {observed.accepted,observed.owned,observed'=observed.with("requests",2).with("calls",if(skip) 0 else 1).with("skipped",if(skip) 1 else 0).with("applied",true).with("owned",false),mark("Finish")}}
  action Drop = all {observed.owned,observed'=observed.with("owned",false),mark("Drop")}
  run earlyTest = init.then(Pending).then(Steer).then(Finish).expect(observed.skipped==1 and observed.reserved==0)
  run reservedTest = init.then(Pending).then(Reserve).then(Steer).then(Finish).expect(observed.calls==1 and observed.skipped==0)
  run dropTest = init.then(Pending).then(Steer).then(Drop).expect(not(observed.applied) and observed.calls==0)
}
