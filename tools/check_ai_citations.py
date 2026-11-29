#!/usr/bin/env python3
"""List the code that has no "AI citation" comment, for the course's AI-use rule (every block an AI tool helped with
needs a citation saying which tool helped and how).

    python tools/check_ai_citations.py [files or folders ...]     (default: notebooks, tools, tests, hadoop)

Databricks notebooks (first line "# Databricks notebook source") are checked cell by cell: every code cell must
contain "AI citation". Markdown cells and "%run" cells are skipped. Other .py and .sh files only need one citation
anywhere in the file. A missing citation is fine for code that was written without AI help, so read the list rather
than adding citations blindly. Exit code 1 if anything is listed.

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this script. Reviewed and tested by Nick Kunde-Lenny.
"""
import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MARK = "AI citation"


def files_under(paths):
    for p in paths:
        if os.path.isfile(p):
            yield p
            continue
        for d, dirs, fs in os.walk(p):
            dirs[:] = [x for x in dirs if x not in ("__pycache__", ".pylibs", "output", ".git")]
            for f in sorted(fs):
                if f.endswith((".py", ".sh")):
                    yield os.path.join(d, f)


def missing_in(path):
    text = open(path, encoding="utf-8", errors="replace").read()
    if not text.startswith("# Databricks notebook source"):
        return [] if MARK in text else ["whole file"]
    out = []
    for i, cell in enumerate(text.split("# COMMAND ----------")):
        lines = [ln for ln in cell.splitlines() if ln.strip() and not ln.startswith("# Databricks notebook source")]
        if not lines or all(ln.startswith("# MAGIC") for ln in lines):
            continue                                   # empty or markdown / %run cell
        if MARK not in cell:
            first = next((ln for ln in lines if not ln.lstrip().startswith("#")), lines[0])
            out.append(f"cell {i}: {first.strip()[:70]}")
    return out


def main():
    paths = sys.argv[1:] or [os.path.join(REPO, d) for d in ("notebooks", "tools", "tests", "hadoop")]
    gaps = 0
    for path in files_under(paths):
        miss = missing_in(path)
        rel = os.path.relpath(path, REPO)
        if miss:
            gaps += len(miss)
            print(f"MISSING  {rel}")
            for m in miss:
                print(f"           {m}")
        else:
            print(f"ok       {rel}")
    print(f"\n{gaps} block(s) without an AI citation" if gaps else "\nevery checked block has an AI citation")
    sys.exit(1 if gaps else 0)


if __name__ == "__main__":
    main()
