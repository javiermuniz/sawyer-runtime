#!/usr/bin/env python3
"""Write the generated parts of tool_list.qnt, and tool_list_faults.qnt.

Run it with no argument to write the parts. Run it with `--check` to see
that the files have the parts that this script gives. Run it with
`--bounded <directory>` to write one model file for each TLC search into
that directory. The gate does both.

The script writes the seed states of specs/kernel/tool_list.qnt between the
SEEDS marks: see specs/seeds.py. It writes specs/kernel/tool_list_faults.qnt,
with one instance for each old rule, and the fault rows of the gate in
specs/kernel/tool_list_cases.tsv. nested_gen.py writes the import of the
nested protocol in tool_list.qnt.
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
PATH = os.path.join(HERE, "tool_list.qnt")
FAULTS_PATH = os.path.join(HERE, "tool_list_faults.qnt")
CASES = os.path.join(HERE, "tool_list_cases.tsv")
IMPORTS = ("types.qnt", "scheduling.qnt", "nested.qnt")
# The name of the old rule, its text, the fixed runs, the invariant that TLC
# must see violated, and the seed for that search.
FAULTS = [
    ("first_list", "The controller kept the list of the start of the run.",
     "queuedTest|scriptTest", "DispatchInCurrentList", "Queued"),
    ("parent_list", "A nested call had the list at the dispatch of its parent call.",
     "scriptTest", "DispatchInCurrentList", "Script"),
    ("unfenced", "The controller changed its list with no commit of the kernel. An answer from before the change started a call.",
     "queuedTest|answeredTest", "GrantOfCurrentList", "Queued"),
    ("restart_first_list", "A new owner after a restart had the first list.",
     "restartTest", "DispatchInCurrentList", "Queued"),
    ("unknown_cause", "Each refusal of the list had the cause of a name that no list has.",
     "causeTest", "CauseTellsWithheld", "Reduced"),
    ("latest_at_start", "The controller found the tool of a dispatch in its last list, not in the list of the grant.",
     "swappedTest|reservedTest", "StartedAsChecked", "Queued"),
    ("stale_start", "The controller started a call with a grant that did not bind the session: after a change of the list, or after a steer.",
     "swappedTest|reservedTest|steeredTest|scriptReservedTest", "StartWhileGrantBinds", "Queued"),
    ("ignore_seal", "The controller ignored the seal at entry.",
     "sealReservedTest", "NoStartAfterSeal", "Script"),
    ("reserve_only", "The controller checked the seal only at reservation.",
     "sealReservedTest", "NoStartAfterSeal", "Script"),
    ("lose_sealed", "The controller lost the receipt of a sealed call.",
     "sealReservedTest", "UnrunGetsEnd", "Script"),
    ("hold_unrun", "The controller gave no result for a call that it did not start.",
     "swappedTest|scriptReservedTest", "UnrunGetsEnd", "Queued"),
    ("not_run_as_error", "A call that did not run got the end of a tool error.",
     "swappedTest|scriptReservedTest|sealReservedTest", "UnrunHasOwnEnd", "Queued"),
    ("restart_on_change", "After a change, the controller started a call that ran one more time.",
     "runsOnTest", "OneStartPerDispatch", "Queued"),
    ("old_declarations", "Each model request had the tool declarations of the first list.",
     "requestTest", "RequestShowsItsList", "Paired"),
    ("split_text", "The system text changed in a second call of the host.",
     "requestTest", "RequestIsOneList", "Paired"),
    ("sticky_removal", "A name that an earlier list did not have stayed refused.",
     "returnedTest|scriptReturnedTest|thereAndBackTest", "RefusedOnlyIfAbsent", "Reduced"),
    ("hold_absent", "A call to a tool that the list did not have waited for a list with that tool.",
     "queuedTest", "OfferedGetsAnswer", "Queued"),
]
SEEDS = [
    ("Queued", "The complete list. The first call runs. The second call has a grant, and its tool is not in the reduced list.",
     'called(0,"kept","removed").then(begun(0)).then(granted(1))'),
    ("Script", "The complete list. The tool of that list runs, and it has two nested calls: one with a grant, and one that waits. The second call waits.",
     'called(0,"swapped","removed").then(begun(0)).then(Nest(0,false,"removed")).then(Nest(0,false,"swapped")).then(kidGranted(0))'),
    ("Reduced", "The reduced list. The first call runs and has a nested call. The second call waits, and its tool is not in the list.",
     'called(1,"swapped","removed").then(begun(0)).then(Nest(0,false,"removed"))'),
    ("Limited", "The reduced list. The tool of that list runs, and it has a nested call to a tool of that list. The second call waits, and its tool is not in the list.",
     'called(1,"swapped","removed").then(begun(0)).then(Nest(0,false,"swapped"))'),
    ("Paired", "The complete list. Each call of the round has its end, and the round has its result messages.",
     'called(0,"kept","removed").then(begun(0)).then(ParentEnd(0,true)).then(ModelAuthorize(1)).then(ModelCurrent(1,2)).then(Pair)'),
]
# TLC visits each state at most this number of steps from a seed.
DEPTH = 6
INIT_DEPTH = 8
FAULT_DEPTH = 6
BEGIN = "  // BEGIN SEEDS (tool_list_gen.py writes this part)\n"
END = "  // END SEEDS\n"
MODULES = "// END PROTOCOL\n"
FIXED = 'module tool_list_fixed { import tool_list_protocol(FAULT="none").* }\n'


def instance(name, fault, source=""):
    return 'module %s { import tool_list_protocol(FAULT="%s").*%s }\n' % (name, fault, source)


def fault_modules():
    """The text of tool_list_faults.qnt."""
    out = """// The old rules of tool_list.qnt: one module for each fault.
// tool_list_gen.py writes this file. Do not change it by hand.
//
// These modules are not in tool_list.qnt, because the Quint tool sends each
// module of a model file, and of each file that the model imports, to the
// checker. That text has a size limit: see specs/one_main.py.
"""
    for fault in FAULTS:
        out += "// %s\n%s" % (fault[1], instance("tool_list_" + fault[0], fault[0], ' from "./tool_list"'))
    return out


def searches():
    """Each TLC search: the module, the fault, the seed, and the depth. No seed: the search from `init`."""
    return ([("tool_list_bounded", "none", None, INIT_DEPTH)]
            + [("tool_list_bounded_" + s[0].lower(), "none", s[0], DEPTH) for s in SEEDS]
            + [("tool_list_bounded_" + f[0], f[0], f[4], FAULT_DEPTH) for f in FAULTS])


def write_bounded(directory):
    """One file for each TLC search: the protocol and one bounded module.

    Each file has the initial action of its own search only. The initial
    action of a seed uses `initAt` of nested.qnt, and Quint refuses an action
    that a second action of the file uses outside of the initial state.
    """
    source = open(PATH).read()
    for name in IMPORTS + ("tlc.json",):
        shutil.copy(os.path.join(HERE, name), directory)
    for name, fault, seed, depth in searches():
        others = "|".join(s[0] for s in SEEDS if s[0] != seed)
        text = re.sub(r"  action init(%s) = [^\n]*\n" % others, "", source)
        imported = 'import tool_list_protocol(FAULT="%s").*' % fault
        bounded = module(name, imported, depth, [seed] if seed else [], None if seed else depth)
        open(os.path.join(directory, name + ".qnt"), "w").write(reduce(text + bounded, name))


def seed_block(protocol):
    block = BEGIN + """  // Seeds for the search: see specs/seeds.py. Each seed test shows that the
  // real actions reach the seed.
"""
    states = last_states(HERE, "tool_list.qnt", protocol, MODULES + FIXED, "tool_list_fixed",
                         [(s[0], s[2]) for s in SEEDS], IMPORTS)
    for (name, text, run), state in zip(SEEDS, states):
        upper = re.sub(r"(?<!^)(?=[A-Z])", "_", name).upper()
        block += ("  // %s\n  pure val SEED_%s = {top:%s,\n    nested:%s,\n    lists:%s}\n"
                  "  action init%s = all {rt::initAt({top:SEED_%s.top,nested:SEED_%s.nested}),l'=SEED_%s.lists}\n"
                  "  run seed%sTest = %s\n    .expect(view==SEED_%s and Safe)\n") % (
                      text, upper, literal(state["nested_protocol::top::s"]), literal(state["tool_list_protocol::rt::n"]),
                      literal(state["tool_list_fixed::tool_list_protocol::l"]), name, upper, upper, upper, name, run, upper)
    return block + END


def main():
    if sys.argv[1:2] == ["--bounded"]:
        write_bounded(sys.argv[2])
        return
    source = open(PATH).read()
    protocol = source[:source.index(MODULES)]
    while BEGIN in protocol:
        protocol = protocol[:protocol.index(BEGIN)] + protocol[protocol.index(END) + len(END):]
    close = protocol.rindex("}\n")
    model = protocol[:close] + seed_block(protocol) + protocol[close:] + MODULES + FIXED
    cases = "".join("%s\t%s\t%s\t%s\n" % (f[0], f[2], f[3], f[4]) for f in FAULTS)
    if sys.argv[1:] == ["--check"]:
        if source != model or open(CASES).read() != cases or open(FAULTS_PATH).read() != fault_modules():
            sys.exit("tool_list.qnt, tool_list_faults.qnt or tool_list_cases.tsv is not current: "
                     "run specs/kernel/tool_list_gen.py")
        return
    open(PATH, "w").write(model)
    open(FAULTS_PATH, "w").write(fault_modules())
    open(CASES, "w").write(cases)


if __name__ == "__main__":
    main()
