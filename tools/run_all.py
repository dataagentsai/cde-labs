"""Run every lab notebook top to bottom on this machine and report pass or fail.

    JUPYTER_PATH=<venv>/share/jupyter python tools/run_all.py [lab-name ...]
Each lab runs in a fresh kernel, as it would in a fresh Colab session.
"""
import sys, time, shutil
from pathlib import Path
import nbformat
from nbclient import NotebookClient

ROOT = Path(__file__).resolve().parent.parent
names = sys.argv[1:] or sorted(p.stem for p in (ROOT / "labs").glob("*.ipynb"))
fresh = "--fresh" in names
names = [n for n in names if n != "--fresh"]
import os, tempfile
base = os.environ.get("LAB_WORKDIR")   # an empty folder per test run, like a fresh Colab session
work = Path(tempfile.mkdtemp(dir=base)) if base else ROOT
if work != ROOT:
    (work / "data").symlink_to(ROOT / "data")
print("working folder:", work)
ok = True
for n in names:
    nb = nbformat.read(ROOT / "labs" / f"{n}.ipynb", as_version=4)
    t = time.time()
    try:
        NotebookClient(nb, kernel_name="cdevenv", timeout=600, resources={"metadata": {"path": str(work)}}).execute()
        out = "".join(o.get("text", "") for c in nb.cells if c.cell_type == "code" for o in c.get("outputs", []))
        print(f"OK    {n}  ({time.time()-t:.0f}s)  PASSED x{out.count('PASSED')}, TRY AGAIN x{out.count('TRY AGAIN')}")
    except Exception as e:
        ok = False
        print(f"FAIL  {n}: {str(e)[-900:]}")
sys.exit(0 if ok else 1)
