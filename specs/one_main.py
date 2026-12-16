#!/usr/bin/env python3
"""Print a model file with only the modules that one main module needs.

The Quint tool puts each module of a file into the text that it sends to
Apalache or TLC, also the modules that the main module does not use. That
text is one string, and Node limits the length of a string. A file with many
fault modules is above the limit. Quint 0.33.1 then ends with exit code 0 and
no result: see sawyer-runtime#14.

The output has the text before the first module, the main module, and each
module of the file that a kept module imports. A module starts at a line
that starts with `module`. An import `from` a different file stays as it is.

usage: one_main.py <model.qnt> <main>
"""
import re
import sys

START = re.compile(r"^module\s+(\w+)", re.M)
COMMENT = re.compile(r"//[^\n]*|/\*.*?\*/", re.S)
# One import: the module, its constants, the names, and the file.
IMPORT = re.compile(
    r"\bimport\s+(\w+)(?:\s*\((?:[^()\"]|\"[^\"]*\")*\))?(?:\s*\.\s*[\w*]+)?(?:\s+as\s+\w+)?(\s+from\s+\")?"
)


def reduce(text, main):
    """`text` without the modules that `main` does not need."""
    starts = [found.start() for found in START.finditer(text)]
    parts = [(None, text[: starts[0]] if starts else text)]
    for begin, end in zip(starts, starts[1:] + [len(text)]):
        parts.append((START.match(text, begin).group(1), text[begin:end]))
    body = {name: part for name, part in parts if name}
    if main not in body:
        sys.exit("one_main.py: the model file has no module %s" % main)
    keep, todo = set(), [main]
    while todo:
        name = todo.pop()
        if name in keep:
            continue
        keep.add(name)
        for used, other_file in IMPORT.findall(COMMENT.sub("", body[name])):
            if other_file:
                continue
            if used not in body:
                sys.exit("one_main.py: module %s imports %s, and the model file has no module %s" % (name, used, used))
            todo.append(used)
    return "".join(part for name, part in parts if name is None or name in keep)


def count(text):
    """The number of modules in `text`."""
    return len(START.findall(text))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    source = open(sys.argv[1]).read()
    reduced = reduce(source, sys.argv[2])
    print("one_main.py: %s needs %d of %d modules" % (sys.argv[2], count(reduced), count(source)), file=sys.stderr)
    sys.stdout.write(reduced)
