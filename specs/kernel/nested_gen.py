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
for nested_trace.qnt with no argument and with `--check`. A model of a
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
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from bounded import module  # noqa: E402
from one_main import reduce  # noqa: E402
PATH = os.path.join(HERE, "nested.qnt")
FAULTS_PATH = os.path.join(HERE, "nested_faults.qnt")
CASES = os.path.join(HERE, "nested_cases.tsv")
TRACE = os.path.join(HERE, "nested_trace.qnt")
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
    ("WAIT_EXCLUSIVE", "wait_exclusive", "exclusiveWaitTest", "NestedNotStuck", "Parents"),
    ("NO_NEST_LIMIT", "no_nest_limit", "nestLimitTest", "NestBound", "Parents"),
    ("EARLY_RECONCILE", "early_reconcile", "reconcileTest", "LiveNeedsParent", "Detached"),
    ("CLOSE_WAITS", "close_waits", "closeTest|lostParentTest", "EndedParentAborts", "Running"),
    ("ABORT_IS_DONE", "abort_is_done", "abortedLostTest", "LostStaysUnknown", "Running"),
    ("SILENT_RECOVERY", "silent_recovery", "announceTest", "UnknownIsAnnounced", "Running"),
    ("RECONCILE_PARENT", "reconcile_parent", "reconcileParentTest", "UnknownHasUnknownParent", "NestedUnknown"),
    ("DROP_HELD", "drop_held", "heldResultTest", "KnownResultHeld", "NestedUnknown"),
    ("ABORT_BEFORE_CLOSE", "abort_before_close", "closeOrderTest", "NoStartWithoutFamily", "Running"),
    ("RECONCILE_RUNNING", "reconcile_running", "reconcileRunningTest", "UnknownPropagates", "NestedUnknown"),
    ("LIST_BY_TOOL", "list_by_tool", "listCancelTest|listUnknownTest", "ResultListsEachCall", "Running"),
    ("LIST_FROM_LOG", "list_from_log", "listReopenTest|listEditTest", "ResultListsEachCall", "Running"),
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


def arguments(on):
    return ",".join("%s=%s" % (f[0], "true" if f[0] == on else "false") for f in FAULTS)


def instance(name, on, source=""):
    return "module %s { import nested_protocol(%s).*%s }\n" % (name, arguments(on), source)


def correct(text):
    """The text, with the correct rules in each import of the protocol."""
    return IMPORT.sub("import nested_protocol(%s)" % arguments(None), text)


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


def literal(value):
    """A value of an ITF trace as a Quint expression."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, list):
        return "[" + ",".join(literal(v) for v in value) + "]"
    if "#bigint" in value:
        return value["#bigint"]
    if "#set" in value:
        return "Set(" + ",".join(literal(v) for v in value["#set"]) + ")"
    if "#map" in value:
        return "Map(" + ",".join("%s->%s" % (literal(k), literal(v)) for k, v in value["#map"]) + ")"
    if "#tup" in value:
        return "(" + ",".join(literal(v) for v in value["#tup"]) + ")"
    return "{" + ",".join("%s:%s" % (k, literal(v)) for k, v in sorted(value.items())) + "}"


def seed_block(protocol):
    """Run each seed in a temporary copy of the model, and read its last state."""
    close = protocol.rindex("}\n")
    runs = "".join("  run seedgen%sTest = %s\n" % (s[0], s[2]) for s in SEEDS)
    block = BEGIN + """  // Seeds for the search. A search from `init` needs seven steps before
  // both model calls run. Each seed test shows that the real actions reach
  // the seed, so a search from a seed is a search of reachable states.
"""
    with tempfile.TemporaryDirectory() as work:
        for name in ("types.qnt", "scheduling.qnt"):
            shutil.copy(os.path.join(HERE, name), work)
        model = os.path.join(work, "nested.qnt")
        open(model, "w").write(protocol[:close] + runs + protocol[close:] + MODULES + instance("nested_fixed", None))
        subprocess.run(["quint", "test", model, "--main=nested_fixed", "--match=seedgen", "--max-samples=1",
                        "--out-itf=" + os.path.join(work, "{test}.itf.json")], check=True, capture_output=True)
        for name, text, run in SEEDS:
            trace = json.load(open(os.path.join(work, "nested_fixed::nested_protocol::seedgen%sTest.itf.json" % name)))
            state = trace["states"][-1]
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
    trace = open(TRACE).read()
    if sys.argv[1:] == ["--check"]:
        current = source == model and open(CASES).read() == cases and trace == correct(trace)
        if not current or open(FAULTS_PATH).read() != fault_modules():
            sys.exit("nested.qnt, nested_faults.qnt, nested_trace.qnt or nested_cases.tsv is not current: "
                     "run specs/kernel/nested_gen.py")
        return
    open(PATH, "w").write(model)
    open(FAULTS_PATH, "w").write(fault_modules())
    open(TRACE, "w").write(correct(trace))
    open(CASES, "w").write(cases)


if __name__ == "__main__":
    main()
