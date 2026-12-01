"""Build a notebook from its `# %%` source file and execute it, so outputs are saved in the .ipynb.

  .venv/bin/python notebooks/build.py notebooks/eda.py            # -> notebooks/eda.ipynb (executed)
  LAKE=data/lake .venv/bin/python notebooks/build.py notebooks/eda.py   # against the one-day sample

The .py file is the source of truth (diffable, testable); the .ipynb is the rendered, executed artefact.
Cells: `# %% [markdown]` starts a markdown cell (its lines start with "# "), `# %%` a code cell.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import nbformat
from nbclient import NotebookClient


def split(src: str):
    cells, kind, buf = [], None, []

    def flush():
        text = "\n".join(buf).strip("\n")
        if kind and text:
            if kind == "markdown":
                text = "\n".join(line[2:] if line.startswith("# ") else line.lstrip("#") for line in text.splitlines())
            cells.append((kind, text))

    for line in src.splitlines():
        if line.startswith("# %% [markdown]"):
            flush(); kind, buf = "markdown", []
        elif line.startswith("# %%"):
            flush(); kind, buf = "code", []
        else:
            buf.append(line)
    flush()
    return cells


def main() -> None:
    src = Path(sys.argv[1]).resolve()
    nb = nbformat.v4.new_notebook()
    nb.cells = [nbformat.v4.new_markdown_cell(t) if k == "markdown" else nbformat.v4.new_code_cell(t)
                for k, t in split(src.read_text())]
    nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
    os.environ.setdefault("LAKE", str(src.parents[1] / "data" / "lake_full"))
    NotebookClient(nb, timeout=900, kernel_name="python3",
                   resources={"metadata": {"path": str(src.parents[1])}}).execute()
    out = src.with_suffix(".ipynb")
    nbformat.write(nb, out)
    print(f"wrote {out} ({len(nb.cells)} cells, executed against LAKE={os.environ['LAKE']})")


if __name__ == "__main__":
    main()
