#!/usr/bin/env python3
"""Write the generated parts of nested.qnt, and nested_faults.qnt.

Run it with no argument to write the parts. Run it with `--check` to see
that the file has the parts that this script gives. Run it with
`--bounded <directory>` to write one model file for each TLC search into
that directory. The gate does both.

A model that imports the protocol with the correct rules gives each fault
constant the value false. Run the script with `--import <file>` to write that
list into each import of the protocol in the file, and with
`--check-import <file>` to see that the file has it. The script does this
for nested_trace.qnt and tool_list.qnt with no argument and with `--check`. A model of a
different repository uses the two options in its own gate.

The script writes two parts of specs/kernel/nested.qnt:
- The seed states between the SEEDS marks. It runs each seed in a temporary
  copy of the model and reads the last state of the trace. Each seed test
  checks its seed.
- The module after the protocol module: the instance for the correct rules.

It writes specs/kernel/nested_faults.qnt: one instance for each fault. These
modules are not in nested.qnt. The Quint tool sends each module of a model
file, and of each file that the model imports, to the checker. That text has
a size limit: see specs/one_main.py. Thus a model that imports nested.qnt gets
only the protocol and the correct rules.

It writes the fault rows of the gate to specs/kernel/nested_cases.tsv.
"""
import os
import re
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from bounded import module  # noqa: E402
from one_main import reduce  # noqa: E402
from seeds import last_states, literal  # noqa: E402
PATH = os.path.join(HERE, "nested.qnt")
FAULTS_PATH = os.path.join(HERE, "nested_faults.qnt")
CASES = os.path.join(HERE, "nested_cases.tsv")
# The models of this directory that import the protocol with the correct rules.
IMPORTERS = [os.path.join(HERE, name) for name in ("nested_trace.qnt", "tool_list.qnt")]
IMPORT = re.compile(r"import nested_protocol\([^)]*\)")
# The constant, the module name, the fixed runs, the invariant that TLC must
# see violated, and the seed for that search.
FAULTS = [
    ("SKIP_GRANT", "skip_grant", "skipGrantTest", "GrantBeforeStart", "Waiting"),
    ("RUN_DENIED", "run_denied", "deniedTest", "DeniedNeverStarts", "Waiting"),
    ("IGNORE_BARRIER", "ignore_barrier", "cancelTest|steerTest", "NoNestBehindBarrier", "Parents"),
    ("IGNORE_PAUSE", "ignore_pause", "pauseTest", "NoStartWhilePaused", "Exclusive"),
    ("IGNORE_PARENT", "ignore_parent", "parentTest", "NoNestAfterParentEnd", "Parents"),
    ("KEEP_UNSTARTED", "keep_unstarted", "keepUnstartedTest|listReadyTest", "LiveNeedsParent", "Parents"),
    ("END_WITH_RUNNING", "end_with_running", "endWithRunningTest", "NoKnownEndWhileNestedRuns", "Running"),
    ("KEEP_PARENT", "keep_parent", "keepParentTest", "UnknownPropagates", "NestedUnknown"),
    ("EARLY_UNKNOWN", "early_unknown", "earlyUnknownTest", "ParentRunsUntilItsEnd", "Running"),
    ("IGNORE_UNKNOWN", "ignore_unknown", "ignoreUnknownTest|refusedAfterUnknownTest", "UnknownEndsNested", "NestedUnknown"),
    ("WAIT_FOR_SIBLING", "wait_for_sibling", "siblingTest|siblingRunTest", "NestedNotStuck", "Parents"),
    ("REPLAY_ON_RESTART", "replay", "replayTest", "LiveNeedsParent", "Parents"),
    ("ACCEPT_STALE", "accept_stale", "staleAnswerTest", "DismissedAtBarrier", "Waiting"),
    ("IGNORE_ORDER", "ignore_order", "orderTest", "CallOrder", "Waiting"),
    ("PARENT_SCOPE", "parent_scope", "exclusiveNestedTest|capacityTest", "ExclusiveAlone", "Parents"),
    ("WAIT_EXCLUSIVE", "wait_exclusive", "exclusiveWaitTest", "NestedNotStuck", "Approval"),
    ("NO_NEST_LIMIT", "no_nest_limit", "nestLimitTest", "NestBound", "Parents"),
    ("EARLY_RECONCILE", "early_reconcile", "reconcileTest", "LiveNeedsParent", "Detached"),
    ("CLOSE_WAITS", "close_waits", "closeTest|lostParentTest|closeAnswerWaitsTest", "EndedParentAborts", "Running"),
    ("ABORT_IS_DONE", "abort_is_done", "abortedLostTest", "LostStaysUnknown", "Running"),
    ("SILENT_RECOVERY", "silent_recovery", "announceTest", "UnknownIsAnnounced", "Running"),
    ("RECONCILE_PARENT", "reconcile_parent", "reconcileParentTest", "UnknownHasUnknownParent", "NestedUnknown"),
    ("DROP_HELD", "drop_held", "heldResultTest", "KnownResultHeld", "NestedUnknown"),
    ("ABORT_BEFORE_CLOSE", "abort_before_close", "closeOrderTest", "NoStartWithoutFamily", "Running"),
    ("RECONCILE_RUNNING", "reconcile_running", "reconcileRunningTest", "UnknownPropagates", "NestedUnknown"),
    ("LIST_BY_TOOL", "list_by_tool", "listCancelTest|listUnknownTest", "ResultListsEachCall", "Running"),
    ("LIST_FROM_LOG", "list_from_log", "listReopenTest|listEditTest", "ResultListsEachCall", "Running"),
    ("REFUSE_EXCLUSIVE", "refuse_exclusive", "refuseExclusiveTest", "NoModeRefusal", "Approval"),
    ("INHERIT_MODE", "inherit_mode", "inheritModeTest", "GrantModeIsToolMode", "Init"),
    ("BESIDE_NESTED", "beside_nested", "besideNestedTest", "ExclusiveAlone", "Beside"),
    ("BESIDE_MODEL", "beside_model", "exclusiveNestedTest", "ExclusiveAtDispatch", "Alone"),
    ("START_NESTED_BESIDE", "start_nested_beside", "startNestedBesideTest", "ExclusiveAlone", "Beside"),
    ("START_MODEL_BESIDE", "start_model_beside", "startModelBesideTest", "ExclusiveAlone", "Alone"),
    ("START_BESIDE_UNKNOWN", "start_beside_unknown", "unknownExclusiveModelTest|unknownExclusiveWriterTest", "NoStartWithUnknownExclusive", "Beside"),
    ("WAITS_UNGRANTED", "waits_ungranted", "waitsUngrantedTest", "ExclusiveAtDispatch", "Approval"),
    ("LATER_FIRST", "later_first", "orderExclusiveTest", "ScheduleOrder", "Approval"),
    ("BESIDE_CLOSED", "beside_closed", "besideClosedTest", "ExclusiveAtDispatch", "Alone"),
    ("ABORT_ON_SEAL", "abort_on_seal", "sealTest", "SealDoesNotAbort", "Running"),
    ("LIST_AT_CLOSE", "list_at_close", "closeListTest", "CloseListIsResultList", "Running"),
    ("NOT_RUN_AS_ERROR", "not_run_as_error", "notRunNestedTest|notRunParentTest|sealedExclusiveTest", "NotRunHasOwnEnd", "Running"),
]
SEEDS = [
    ("Parents", "Two parents run, and each one has a nested call that waits for its authorization.",
     "bothRun.then(Nest(0,false)).then(Nest(1,false))"),
    ("Running", "Two parents run, and each one has a nested call that runs.",
     "bothRun.then(Nest(0,false)).then(Nest(1,false)).then(started(0)).then(started(1))"),
    ("Sibling", "The second model call has an unknown result. The first one runs and has a nested call.",
     "bothRun.then(ParentEnd(1,false)).then(Nest(0,false))"),
    ("Waiting", "One nested call waits for an approval, and the host decides the next one. The second model call waits.",
     "firstRuns(false,false).then(Nest(0,false)).then(Nest(0,false)).then(Authorize(0)).then(AnswerCurrent(0,1)).then(Authorize(1))"),
    ("Exclusive", "An exclusive parent has an exclusive nested call with a grant, and one more nested call.",
     "firstRuns(true,false).then(Nest(0,true)).then(Nest(0,false)).then(granted(0))"),
    ("Detached", "A parent ended with no known result while its nested call runs.",
     "firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(ParentEnd(0,false))"),
    ("Closing", "The tool of the first parent ended while its nested call runs. That call has an abort request.",
     "bothRun.then(Nest(0,false)).then(Nest(1,false)).then(started(0)).then(started(1)).then(Close(0))"),
    ("NestedUnknown", "A nested call has an unknown result. Its parent runs, and the other parent has a nested call.",
     "bothRun.then(Nest(0,false)).then(Nest(1,false)).then(started(0)).then(Complete(0,false))"),
    ("Alone", "A parent has an exclusive nested call with a grant. The second model call has its grant and does not run.",
     "alone"),
    ("Beside", "A parent has a parallel nested call and then an exclusive one. The other parent has an exclusive one. Each one has its grant.",
     "beside"),
    ("Approval", "Two parallel parents each have an exclusive nested call. The first one waits for an approval, and the second one has its grant.",
     "approval"),
]
# TLC visits each state at most this number of steps from a seed. The number
# of states grows about five times with each step: 1.5 million states at 7
# steps from the seed `Parents`, and 7.3 million at 8 steps (130 s).
DEPTH = 8
# `init` has few choices in its first steps: seven steps pass before both
# model calls run.
INIT_DEPTH = 10
FAULT_DEPTH = 8
BEGIN = "  // BEGIN SEEDS (nested_gen.py writes this part)\n"
END = "  // END SEEDS\n"
MODULES = "// BEGIN MODULES (nested_gen.py writes this part)\n"


def arguments(on, changes=1):
    """The constants of the protocol. `changes`: the changes of the policy revision in one run."""
    return ",".join("%s=%s" % (f[0], "true" if f[0] == on else "false") for f in FAULTS) + ",POLICY_CHANGES=%d" % changes


def instance(name, on, source=""):
    return "module %s { import nested_protocol(%s).*%s }\n" % (name, arguments(on), source)


def correct(text):
    """The text, with the correct rules in each import of the protocol.

    An import keeps its number of changes of the policy revision. An import
    with no such constant gets one change.
    """
    def imported(found):
        changes = re.search(r"POLICY_CHANGES=(\d+)", found.group(0))
        return "import nested_protocol(%s)" % arguments(None, int(changes.group(1)) if changes else 1)
    return IMPORT.sub(imported, text)


def bounded(name, on, depth):
    imported = "import nested_protocol(%s).*" % arguments(on)
    return module(name, imported, depth, [s[0] for s in SEEDS], INIT_DEPTH)


def modules():
    return MODULES + instance("nested_fixed", None)


def fault_modules():
    """The text of nested_faults.qnt."""
    out = """// The old rules of nested.qnt: one module for each fault constant.
// nested_gen.py writes this file. Do not change it by hand.
//
// These modules are not in nested.qnt, because the Quint tool sends each
// module of a model file, and of each file that the model imports, to the
// checker. That text has a size limit: see specs/one_main.py.
"""
    for fault in FAULTS:
        out += instance("nested_" + fault[1], fault[0], ' from "./nested"')
    return out


def write_bounded(directory):
    """One file for each TLC search: the protocol and one bounded module.

    See specs/bounded.py and specs/one_main.py. The complete state graph is
    too large: the model keeps the history of each start and each answer.
    """
    source = open(PATH).read()
    for name in ("types.qnt", "scheduling.qnt", "tlc.json"):
        shutil.copy(os.path.join(HERE, name), directory)
    files = [("nested_bounded", None, DEPTH)] + [("nested_bounded_" + f[1], f[0], FAULT_DEPTH) for f in FAULTS]
    for name, on, depth in files:
        open(os.path.join(directory, name + ".qnt"), "w").write(reduce(source + bounded(name, on, depth), name))


def seed_block(protocol):
    """Run each seed in a temporary copy of the model, and read its last state."""
    block = BEGIN + """  // Seeds for the search. A search from `init` needs seven steps before
  // both model calls run. Each seed test shows that the real actions reach
  // the seed, so a search from a seed is a search of reachable states.
"""
    states = last_states(HERE, "nested.qnt", protocol, MODULES + instance("nested_fixed", None), "nested_fixed",
                         [(s[0], s[2]) for s in SEEDS], ("types.qnt", "scheduling.qnt"))
    for (name, text, run), state in zip(SEEDS, states):
        nested = literal(state["nested_fixed::nested_protocol::n"])
        top = literal(state["nested_protocol::top::s"])
        upper = re.sub(r"(?<!^)(?=[A-Z])", "_", name).upper()
        block += ("  // %s\n  pure val SEED_%s = {top:%s,\n    nested:%s}\n"
                  "  action init%s = all {top::s'=SEED_%s.top,n'=SEED_%s.nested}\n"
                  "  run seed%sTest = %s\n    .expect(view==SEED_%s and Safe)\n") % (
                      text, upper, top, nested, name, upper, upper, name, run, upper)
    return block + END


def main():
    if sys.argv[1:2] == ["--bounded"]:
        write_bounded(sys.argv[2])
        return
    if sys.argv[1:2] == ["--import"]:
        text = open(sys.argv[2]).read()
        open(sys.argv[2], "w").write(correct(text))
        return
    if sys.argv[1:2] == ["--check-import"]:
        text = open(sys.argv[2]).read()
        if not IMPORT.search(text) or text != correct(text):
            sys.exit("%s does not import the protocol with each constant: run nested_gen.py --import" % sys.argv[2])
        return
    source = open(PATH).read()
    protocol = source[:source.index(MODULES)] if MODULES in source else source[:source.index("module nested_fixed")]
    while BEGIN in protocol:
        protocol = protocol[:protocol.index(BEGIN)] + protocol[protocol.index(END) + len(END):]
    close = protocol.rindex("}\n")
    model = protocol[:close] + seed_block(protocol) + protocol[close:] + modules()
    cases = "".join("%s\t%s\t%s\t%s\n" % (f[1], f[2], f[3], f[4]) for f in FAULTS)
    importers = [(path, open(path).read()) for path in IMPORTERS]
    if sys.argv[1:] == ["--check"]:
        current = source == model and open(CASES).read() == cases and all(text == correct(text) for _, text in importers)
        if not current or open(FAULTS_PATH).read() != fault_modules():
            sys.exit("nested.qnt, nested_faults.qnt, nested_cases.tsv, or a model that imports the protocol "
                     "is not current: run specs/kernel/nested_gen.py")
        return
    open(PATH, "w").write(model)
    open(FAULTS_PATH, "w").write(fault_modules())
    for path, text in importers:
        open(path, "w").write(correct(text))
    open(CASES, "w").write(cases)


if __name__ == "__main__":
    main()
