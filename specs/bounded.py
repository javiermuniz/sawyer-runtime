#!/usr/bin/env python3
"""Write the bounded module of a TLC search.

TLC visits each state that is at most a fixed number of steps from an initial
state, because the bounded module counts the steps. The complete state graph
of a model with history variables is too large. The bounded module must be in
the file of the protocol module, and that file must be small, or the Quint
tool does not start TLC.

usage: bounded.py <module name> <import line> <depth> <seed>...

The module has the action `bounded<seed>` for each seed: the action
`init<seed>` of the protocol, with <depth> steps left. Its step is
`boundedStep`. Append the output to a copy of the protocol module.
"""
import sys


def module(name, imported, depth, seeds, init_depth=None):
    """The module text. With `init_depth`, it also has `boundedInit` from `init`."""
    out = "module %s {\n  %s\n  var left:int\n" % (name, imported)
    if init_depth is not None:
        out += "  action boundedInit = all {init,left'=%d}\n" % init_depth
    for seed in seeds:
        out += "  action bounded%s = all {init%s,left'=%d}\n" % (seed, seed, depth)
    return out + "  action boundedStep = all {left>0,step,left'=left-1}\n}\n"


if __name__ == "__main__":
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    sys.stdout.write(module(sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4:]))
