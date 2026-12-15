#!/usr/bin/env python3
"""Make the seed states of a TLC search from fixed runs of a model.

A search from `init` needs many steps before it reaches the states of
interest. A seed is the last state of a fixed run, as a value in the model.
A seed test in the model shows that the real actions reach the seed, so a
search from a seed is a search of reachable states.

`last_states` runs each fixed run in a temporary copy of the model, and
reads the last state of its trace. `literal` writes a value of that trace as
a Quint expression.
"""
import json
import os
import shutil
import subprocess
import tempfile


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


def last_states(directory, name, protocol, modules, main, runs, imports):
    """The last state of each fixed run of `runs`, in the order of `runs`.

    `protocol` is the text of the protocol module, with no seed. `runs` has
    one pair for each run: a name and the run. The copy of the model gets the
    name `name`, the text `modules` after the protocol, and the files
    `imports` of `directory` beside it. The trace of a run of the protocol
    module `inner` has the name `<main>::<inner>::seedgen<name>Test`.
    """
    close = protocol.rindex("}\n")
    text = "".join("  run seedgen%sTest = %s\n" % run for run in runs)
    inner = protocol[protocol.rindex("\nmodule ", 0, close) + 8:].split()[0]
    with tempfile.TemporaryDirectory() as work:
        for file in imports:
            shutil.copy(os.path.join(directory, file), work)
        model = os.path.join(work, name)
        open(model, "w").write(protocol[:close] + text + protocol[close:] + modules)
        subprocess.run(["quint", "test", model, "--main=" + main, "--match=seedgen", "--max-samples=1",
                        "--out-itf=" + os.path.join(work, "{test}.itf.json")], check=True, capture_output=True)
        return [json.load(open(os.path.join(work, "%s::%s::seedgen%sTest.itf.json" % (main, inner, run[0]))))["states"][-1]
                for run in runs]
