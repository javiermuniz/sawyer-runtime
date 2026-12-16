// One lane, one tool, one steering ID. Each action is a committed transition.
// External effects are outside the transaction; a crash can make them uncertain.
module control {
  const OLD: bool
  var phase: int // 0 model, 1 unstarted tool, 2 running, 3 settled, 4 closed, 5 uncertain
  var epoch: int
  var accepted: bool
  var applied: bool
  var target: int
  var badDispatch: bool
  var effects: int
  action init = all { phase' = 0, epoch' = 0, accepted' = false,
    applied' = false, target' = 0, badDispatch' = false, effects' = 0 }
  action Admit = all {
    not(accepted), accepted' = true, applied' = applied,
    target' = if (phase == 4) 2 else 1,
    epoch' = if (phase == 4) epoch else epoch + 1,
    phase' = phase, badDispatch' = badDispatch, effects' = effects,
  }
  action Duplicate = all { accepted, phase' = phase, epoch' = epoch,
    accepted' = accepted, applied' = applied, target' = target,
    badDispatch' = badDispatch, effects' = effects }
  action Response = all { phase == 0, phase' = 1, epoch' = epoch,
    accepted' = accepted, applied' = applied, target' = target,
    badDispatch' = badDispatch, effects' = effects }
  action Reserve = all { phase == 1, OLD or epoch == 0,
    phase' = 2, badDispatch' = (badDispatch or epoch != 0), effects' = effects + 1,
    epoch' = epoch, accepted' = accepted, applied' = applied, target' = target }
  action Suppress = all { phase == 1, epoch != 0, phase' = 3,
    epoch' = epoch, accepted' = accepted, applied' = applied, target' = target,
    badDispatch' = badDispatch, effects' = effects }
  action Complete = all { phase == 2, phase' = 3, epoch' = epoch,
    accepted' = accepted, applied' = applied, target' = target,
    badDispatch' = badDispatch, effects' = effects }
  action Apply = all { phase == 3, accepted, not(applied), target == 1,
    applied' = true, phase' = phase, epoch' = epoch, accepted' = accepted,
    target' = target, badDispatch' = badDispatch, effects' = effects }
  action Finish = all { phase == 3, not(accepted) or applied,
    phase' = 4, epoch' = epoch, accepted' = accepted, applied' = applied,
    target' = target, badDispatch' = badDispatch, effects' = effects }
  action Crash = all { phase == 2, phase' = 5, epoch' = epoch,
    accepted' = accepted, applied' = applied, target' = target,
    badDispatch' = badDispatch, effects' = effects }
  action Reconcile = all { phase == 5, phase' = 3, epoch' = epoch,
    accepted' = accepted, applied' = applied, target' = target,
    badDispatch' = badDispatch, effects' = effects }
  // Failed commits and lost acknowledgments do not erase committed controls.
  action Restart = all { phase != 2, phase' = phase, epoch' = epoch,
    accepted' = accepted, applied' = applied, target' = target,
    badDispatch' = badDispatch, effects' = effects }
  action step = any { Admit, Duplicate, Response, Reserve, Suppress, Complete,
    Apply, Finish, Crash, Reconcile, Restart }
  val NoStaleDispatch = not(badDispatch)
  val NoBlindReplay = effects <= 1
  val ClosedControlHasOwner = (phase == 4 and accepted) implies (applied or target == 2)
  val Safe = NoStaleDispatch and NoBlindReplay and ClosedControlHasOwner
  val NoCompletion = phase != 4
  val NoSuccessor = target != 2
}
module control_fixed { import control(OLD = false).* }
module control_old { import control(OLD = true).* }
