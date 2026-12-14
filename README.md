# AutoLEI on NCI Gadi — Full End-to-End Parallel Computing Guide

This kit is purpose-built for **NCI Australia — Gadi** (PBS Pro), covering the **complete headless AutoLEI workflow** end-to-end:

`Raw Convert (MRC/EMD/NXS -> SMV)` → `XDS Input Generation` → `Round 1: Parallel P1 XDS + Phase Analysis` → `Round 2: CellCorr + Parallel Cell-Mode XDS` → `Round 3 (Optional): Parallel XDSRefine` → `Auto-Picker` → `Merge` → `Cluster` → `SHELX & SHELXT`

It scales across multiple compute nodes using **Hybrid OpenMPI (`nci-parallel`) + OpenMP (`xds_par`)** with NUMA-aware core pinning, per-node local SSD (`$PBS_JOBFS`, up to 400 GB/node), and optional access to Gadi's **1 PB I/O Intensive NVMe system** (`-l iointensive=N` mounted at `/iointensive`).

---

## Table of Contents

1. [End-to-End Parallel Architecture](#1-end-to-end-parallel-architecture)
2. [Kit File Overview](#2-kit-file-overview)
3. [One-Time Environment Setup on Gadi](#3-one-time-environment-setup-on-gadi)
4. [Full End-to-End Workflow Walkthrough](#4-full-end-to-end-workflow-walkthrough)
5. [`config.env` Parameters, Queues & `iointensive` Storage](#5-configenv-parameters-queues--iointensive-storage)
6. [Round 2 (CellCorr), Round 3 (XDSRefine), Merge & SHELX](#6-round-2-cellcorr-round-3-xdsrefine-merge--shelx)
7. [Monitoring, SU Accounting & Troubleshooting](#7-monitoring-su-accounting--troubleshooting)
8. [CLI Reference (`autolei-gadi`)](#8-cli-reference-autolei-gadi)

---

## 1. End-to-End Parallel Architecture

AutoLEI and the underlying `xds_par` / `xscale_par` binaries are **single-node shared-memory (OpenMP)** programs rather than distributed MPI applications. This kit orchestrates the entire workflow across three dependency-chained PBS stages:

```text
[Stage 0 — Optional] 00_gadi_convert.pbs (normal queue + optional -l iointensive=1)
  autolei-process convert (mrc/emd/nxs -> SMV) + xds-generate + 01_prepare_tasks.sh
        │  (-W depend=afterok:<JOB0>)
        ▼
[Stage 1 — Multi-Node] 02_gadi_xds_parallel.pbs (normal / normalsr + optional -l iointensive=N)
  mpirun (NUMA-pinned) + nci-parallel dispatches run_one_dataset.sh across all crystals:
    ├─ PARALLEL_MODE="xds"      -> Initial P1 or Cell-Corrected (--cell) XDS
    ├─ PARALLEL_MODE="geometry" -> Joint ED geometry refinement per crystal
    └─ PARALLEL_MODE="refine"   -> XDSRefine (divergence/scale/geometry) + XDS (--cell)
  * Automatically syncs XDS.INP MAXIMUM_NUMBER_OF_JOBS / PROCESSORS (prevents oversubscription)
  * Per-rank config isolation + optional fast staging ($PBS_JOBFS or /iointensive)
  * Partial-failure resilient: preserves logs & records failed crystals without cancelling Stage 2
        │  (-W depend=afterok:<JOB1>)
        ▼
[Stage 2 — Single Node, 8 cores] 03_gadi_post_merge.pbs
  1. XDSBatchWorkflow().refresh_results() -> Rebuilds xdsrunner.xlsx / xdsrunner2.xlsx
  2. autolei-process phase-analyse        -> Cell grouping & symmetry evidence (PARTIAL-resilient)
  3. (Optional) AUTO_FILTER_PICKER        -> Filters workbook into xdspicker.xlsx (.bak preserved)
  4. (Optional) autolei-process merge     -> XSCALE merge (writes merge/XSCALE.LP + correlation-inputs.json)
  5. (Optional) autolei-process cluster   -> Intensity correlation clustering (reads merge output)
  6. (Optional) shelx -> shelxt           -> XDSCONV & SHELXT (can also run standalone via --stage2-only)
```

---

## 2. Kit File Overview

You can use **either** the **Single-File Standalone Script (`autolei_gadi_allinone.pbs`)** — copy one file, edit the top block, and run `qsub autolei_gadi_allinone.pbs` — **or** the **Modular Multi-Stage Kit** (`submit_pipeline.sh` + `config.env`) which chains Stage 0 / Stage 1 / Stage 2 into separate right-sized PBS jobs to save SU.

| File | Where It Runs | Purpose |
|---|---|---|
| **`autolei-gadi` + `gadi_pbs_cli.py`** | Login Node (SSH) | **Rocky Linux 8/9/10 CLI Submitter:** Zero-dependency Python 3.9+ (up to latest 3.x) CLI with ASCII topology/pipeline/wave/queue graphs, interactive `wizard`, `submit` (`qsub`), `validate`, `graph`, `render`, `status`, `inspect`, `cancel`, `su`, `logs`, and `preset` (see [Section 8](#8-cli-reference-autolei-gadi)) |
| **`autolei_gadi_allinone.pbs`** | Compute Node | **Standalone All-in-One PBS Script:** Copy a single file, edit `#PBS` + `USER CONFIGURATION`, and submit directly with `qsub autolei_gadi_allinone.pbs` (no external files needed!) |
| `config.env` | Login / Compute | Modular kit central config (project, queue, `iointensive` resource, nodes, cores, CellCorr, XDSRefine, Auto-Picker, merge/SHELX toggles) |
| `00_gadi_convert.pbs` | Compute | **Stage 0 (Optional):** Converts raw `.mrc`/`.emd`/`.nxs` stacks to SMV `.img`, runs `xds-generate`, and refreshes `tasks.txt` |
| `01_prepare_tasks.sh` | Login / Stage 0 | Discovers all `XDS.INP` datasets and writes POSIX-quoted `tasks.txt`; pass `--generate` to create `XDS.INP` first |
| `02b_apply_cell_corr.sh` | Login Node | **CellCorr helper:** Writes `Cell_information.txt` and applies `SPACE_GROUP_NUMBER` & `UNIT_CELL_CONSTANTS` to all `XDS.INP` files |
| `run_one_dataset.sh` | Compute Node | Single-dataset worker invoked by `nci-parallel`; syncs XDS threads, supports `xds \| geometry \| refine`, fast staging (`$PBS_JOBFS` / `/iointensive`), and fault-tolerant logging |
| `02_gadi_xds_parallel.pbs` | Compute Node | **Stage 1:** Multi-node NUMA-aligned `mpirun + nci-parallel` execution across all datasets |
| `03_gadi_post_merge.pbs` | Compute Node | **Stage 2:** Single-node (8 cores) Excel rebuild, `phase-analyse`, optional auto-picker filtering, `cluster`, `merge`, `shelx`, and `shelxt` |
| `submit_pipeline.sh` | Login Node | One-command launcher with preflight validation supporting `--with-convert`, `--apply-cell`, and `--stage2-only` |
| `autolei_gadi.def` | Container Build | Optional Singularity/Apptainer definition file with headless PyQt system libraries pre-installed |

---

## 3. One-Time Environment Setup on Gadi

> **Important Gadi Guidelines:** Compute nodes have **no internet access**, and `$HOME` has a small quota with slower I/O. Install software under `/g/data/<YOUR_PROJ>/apps/` and place active experimental datasets under `/scratch/<YOUR_PROJ>/$USER/`.

### Step 3.1: Upload This Kit to Gadi & Normalize Line Endings

```bash
scp -r gadi_autolei_pbs <YOUR_USER>@gadi.nci.org.au:/g/data/<YOUR_PROJ>/apps/
```

On a Gadi login node:
```bash
ssh <YOUR_USER>@gadi.nci.org.au
cd /g/data/<YOUR_PROJ>/apps/gadi_autolei_pbs

sed -i 's/\r$//' config.env *.sh *.pbs *.py autolei-gadi
chmod +x 01_prepare_tasks.sh 02b_apply_cell_corr.sh run_one_dataset.sh submit_pipeline.sh autolei-gadi gadi_pbs_cli.py
```

### Step 3.2: Install XDS (and Optional SHELXT) under `/g/data`

```bash
mkdir -p /g/data/<YOUR_PROJ>/apps/xds
cd /g/data/<YOUR_PROJ>/apps/xds

curl -L -O https://xds.mr.mpg.de/XDS-gfortran_Linux_x86_64.tar.gz
tar -xzf XDS-gfortran_Linux_x86_64.tar.gz --strip-components=1
chmod +x xds_par xscale_par xdsconv
./xds_par -h | head -n 5
```
> Copy your licensed `shelxt` (and optional `xprep`) binary into `/g/data/<YOUR_PROJ>/apps/xds` if you plan to enable `RUN_SHELXT=true`.

### Step 3.3: Install AutoLEI (Choose Option A or Option B)

#### Option A: Native Python Virtual Environment (Fastest — Recommended First)
```bash
module load python3/3.12.1
mkdir -p /g/data/<YOUR_PROJ>/apps/venvs
python3 -m venv /g/data/<YOUR_PROJ>/apps/venvs/autolei
source /g/data/<YOUR_PROJ>/apps/venvs/autolei/bin/activate
pip install --upgrade pip autolei

export PATH="/g/data/<YOUR_PROJ>/apps/xds:$PATH"
export QT_QPA_PLATFORM=offscreen MPLBACKEND=Agg
autolei-doctor
```

#### Option B: Singularity / Apptainer Container (Optional — Best for Missing Qt `.so` Libs or Very Large Multi-Node Runs)
```bash
# On a Linux build host with root or --fakeroot:
apptainer build autolei_gadi.sif autolei_gadi.def
scp autolei_gadi.sif <YOUR_USER>@gadi.nci.org.au:/g/data/<YOUR_PROJ>/apps/containers/
```
Then set `USE_SINGULARITY=true` in `config.env`.

---

## 4. Full End-to-End Workflow Walkthrough

### Step 4.1: Place Data on `/scratch` & Edit `config.env`

Put your project directory under `/scratch/<YOUR_PROJ>/$USER/microed_project` and configure `PBS_PROJECT`, `PBS_QUEUE`, `NODES`, `NCORES_PER_TASK`, and `PROJECT_DIR` in `config.env`.

### Step 4.2: Submit Round 1 (Initial P1 XDS + Phase Analysis)

- **CLI Submitter with ASCII Graphs (Rocky Linux 8/9/10 & Gadi SSH — Zero X11/Dependencies)**:
  ```bash
  # Interactive guided wizard (renders ASCII pipeline, NUMA topology & wave graph):
  ./autolei-gadi wizard

  # Scriptable one-liner dry-run / submit with ASCII topology & wave chart:
  ./autolei-gadi graph -P xy12 -q normal --nodes 2 --cores-per-task 12 --datasets 40
  ./autolei-gadi submit -P xy12 -q normal --nodes 2 --cores-per-task 12 --datasets 40 --dry-run
  ./autolei-gadi status         # qstat table + ASCII queue state bar chart
  ./autolei-gadi su -P xy12     # nci_account SU balance
  ./autolei-gadi logs --latest  # tail last 80 lines of newest PBS log
  ```
- **Direct Single-File `qsub` Option (copy 1 script, submit with 1 `qsub`)**:
  ```bash
  # Edit #PBS -P and USER CONFIGURATION at the top of autolei_gadi_allinone.pbs, then:
  qsub autolei_gadi_allinone.pbs
  ```
- **Modular Multi-Stage Option (saves SU by running Stage 2 on 8 cores instead of all Stage 1 nodes)**:
  - Starting from raw `.mrc` / `.emd` / `.nxs` files: `./submit_pipeline.sh --with-convert`
  - Starting from SMV `.img` files with `Input_parameters.txt`: `./01_prepare_tasks.sh --generate && ./submit_pipeline.sh`
  - Starting from existing `XDS.INP` files: `./01_prepare_tasks.sh && ./submit_pipeline.sh`

When Round 1 finishes, inspect `${PROJECT_DIR}/xdsrunner.xlsx`, `${PROJECT_DIR}/phase_reports/phase_analysis_summary.txt`, and any failed datasets listed in `${PROJECT_DIR}/pbs_logs/failed_datasets_*.tsv`.

---

## 5. `config.env` Parameters, Queues & `iointensive` Storage

### Compute Queues & NUMA Alignment

`NCORES_PER_TASK` **must evenly divide** the physical cores per node. Choosing a divisor of cores-per-NUMA enables automatic NUMA-local OpenMPI pinning (`--map-by ppr:...:NUMA:PE=...`):

| Gadi Compute Queue | Node Hardware (Max PBS `mem`) | NUMA Layout | Recommended `NCORES_PER_TASK` | Concurrent Datasets / Node (`PPR`) | Max `$PBS_JOBFS` / Node | Max Nodes & Charge Rate |
|---|---|---|---|---|---|---|
| `normal` | 48 cores / 192 GB (**190 GB** max PBS `mem`) | 4 × 12 cores | `12` (NUMA-aligned, default) or `6` | `4` (or `8`) | 400 GB / node | 432 nodes (20,736c) · **2 SU/hr** |
| `express` | 48 cores / 192 GB (**190 GB** max PBS `mem`) | 4 × 12 cores | `12` (NUMA-aligned) or `6` | `4` (or `8`) | 400 GB / node | 66 nodes (3,168c) · **6 SU/hr** |
| `normalsr` | 104 cores / 512 GiB (**500 GB** max PBS `mem`) | 8 × 13 cores | `13` (NUMA-aligned) or `26` | `8` (or `4`) | 400 GB / node | 100 nodes (10,400c) · **2 SU/hr** |
| `expresssr` | 104 cores / 512 GiB (**500 GB** max PBS `mem`) | 8 × 13 cores | `13` (NUMA-aligned) or `26` | `8` (or `4`) | 400 GB / node | 20 nodes (2,080c) · **6 SU/hr** |

> **Official NCI Gadi PBS Rules ([opus.nci.org.au](https://opus.nci.org.au/)):**
> - **Max requestable `PBS_MEM` per node** is **190 GB** on `normal`/`express` and **500 GB** on `normalsr`/`expresssr` (OS overhead is reserved from the physical 192 GB / 512 GiB). Requesting 192 GB or 512 GB per node is rejected by PBS Pro.
> - **Multi-node `-l jobfs=` is divided equally across nodes** (just like `mem`). Both `submit_pipeline.sh` and `autolei-gadi` automatically multiply your per-node `jobfs` setting by `NODES` when constructing `-l jobfs=`.

### Node Scaling Limits & SU-Efficient Sizing

The PBS scripts and `autolei-gadi` CLI enforce NCI Gadi's official queue limits (**432 nodes / 20,736 cores** on `normal`, **66 nodes / 3,168 cores** on `express`, **100 nodes / 10,400 cores** on `normalsr`, **20 nodes / 2,080 cores** on `expresssr`, plus walltime-by-core-count tiers) and support sub-node single-node tests (`12` or `24` cores in `allinone` mode; single-worker `NTASKS=1` jobs automatically bypass `nci-parallel` via a direct loop).

- **Effective Node Cap:** Because each MPI worker processes **1 crystal dataset**, never exceed `ceil(total_datasets / PPR)` nodes (extra workers will sit idle).
- **Recommended Sweet Spot (3–6 Waves):** Crystal runtimes vary; targeting **3–6 waves** (e.g., 2–4 nodes for 40–80 crystals) allows `nci-parallel` dynamic scheduling to keep all nodes >90% utilized rather than waiting on a single slow crystal.
- **All-in-One vs. Modular Mode:**
  - **1–2 nodes or quick tests:** Use `autolei_gadi_allinone.pbs` (single `qsub`).
  - **4+ nodes (hundreds of crystals):** Use Modular mode (`submit_pipeline.sh` / `./autolei-gadi submit --mode modular`) so all Stage 1 compute nodes are released immediately before Stage 2 runs on 8 cores.

### Processes & Threads per Node

During Stage 1, each compute node runs `PPR = cores_per_node / NCORES_PER_TASK` concurrent MPI worker processes. Under the default `XDS_MAX_JOB=1`, each worker spawns **1 active `xds_par` compute process** using `NCORES_PER_TASK` OpenMP threads (process tree: `nci-parallel -> bash -> python3 -> xds_par`, where only `xds_par` consumes CPU):

| Gadi Queue | `NCORES_PER_TASK` | Concurrent `xds_par` Processes / Node (`PPR`) | OpenMP Threads / Process | NUMA Alignment |
|---|---|---|---|---|
| `normal` / `express` (48 cores) | `12` (default) | **4 processes / node** | 12 threads (= 48 total) | 1 NUMA domain / process |
| `normal` / `express` (48 cores) | `6` | **8 processes / node** | 6 threads (= 48 total) | 2 processes / NUMA domain |
| `normal` / `express` (48 cores) | `8` / `24` | **6 / 2 processes / node** | 8 / 24 threads (= 48 total) | Cross-NUMA / 1 socket |
| `normalsr` / `expresssr` (104 cores) | `13` (recommended) | **8 processes / node** | 13 threads (= 104 total) | 1 NUMA domain / process |
| `normalsr` / `expresssr` (104 cores) | `26` | **4 processes / node** | 26 threads (= 104 total) | 2 NUMA domains / process |

- If `XDS_MAX_JOB` is raised above `1` (e.g., `2`), `run_one_dataset.sh` automatically divides `MAXIMUM_NUMBER_OF_PROCESSORS` by `XDS_MAX_JOB` (`NCORES_PER_TASK / XDS_MAX_JOB`) and disables `OMP_PROC_BIND` so concurrent sub-jobs do not pin onto overlapping cores.
- **OpenMPI & OpenMP Affinity (NCI Opus Best Practice):** Stage 1 launches `mpirun --map-by ppr:...:NUMA:PE=${NCORES_PER_TASK} --report-bindings` (omitting redundant `--bind-to core` so `:PE=N` sets the multi-core cpuset cleanly across OpenMPI 4.1/5.x and logs exact hardware bindings). Workers set `OMP_PLACES=cores`, `OMP_PROC_BIND=true` (when `XDS_MAX_JOB=1`), `OMP_STACKSIZE=64M`, `ulimit -s unlimited`, and `OPENBLAS`/`MKL`/`NUMEXPR_NUM_THREADS=1`.
- **Stage 0 (`convert`) & Stage 2 (`post_merge`)** keep `OMP_NUM_THREADS=1` for Python worker pools (`convert`, `xds-generate`, `refresh_results`, `phase-analyse`, `auto-picker`) to prevent nested oversubscription, and enable OpenMP threads only for native Fortran tools (`merge`/`cluster` `xscale_par` capped at `4`; `shelxt` capped to 1 NUMA domain, `12`/`13` cores).

### OS & Python Compatibility + ASCII Graph Preview

- **Rocky Linux 8 / 9 / 10 & Latest Python:** `autolei-gadi` and `gadi_pbs_cli.py` use only the non-deprecated Python standard library (zero third-party dependencies), supporting **Python 3.9 through the latest 3.14 / 3.15+** natively over SSH. AutoLEI itself supports Python 3.9–3.14 (`pyproject.toml`).
- Run `./autolei-gadi graph -P xy12 -q normal --nodes 2 --cores-per-task 12 --datasets 40` to preview the exact pipeline flow, per-node NUMA worker layout, and wave schedule in pure ASCII before submitting.

### How to Use Gadi's `iointensive` System Properly

> **Important:** On NCI Gadi, **`iointensive` is a PBS storage resource (`-l iointensive=N`, mounted at `/iointensive`), NOT a compute queue (`-q`)**. Passing `-q iointensive` will fail with `Unknown queue`.

- **Standard fast staging (≤ 400 GB/node):** Keep `USE_IOINTENSIVE=false`, set `USE_FAST_STAGE=true` and `JOBFS_XDS="200GB"` (up to `400GB` per node). Each worker stages only that crystal's files (never sibling crystals!) into local NVMe `$PBS_JOBFS` and syncs non-`.img` outputs back to `/scratch`.
- **Ultra-heavy I/O or > 400 GB/node:** Keep `PBS_QUEUE="normal"` (or `normalsr`), and set `USE_IOINTENSIVE=true`, `IOINTENSIVE_UNITS=1`, and `USE_FAST_STAGE=true`. `submit_pipeline.sh` automatically appends `-l iointensive=1` and workers stage through `/iointensive` (ephemeral 1 PB NVMe tier; results are synced back to `/scratch` before job exit).
- **Thread & Stack Control:** Keep `XDS_MAX_JOB=1` and `SYNC_XDS_THREADS=true` so XDS sets `MAXIMUM_NUMBER_OF_JOBS=1` and `MAXIMUM_NUMBER_OF_PROCESSORS=${NCORES_PER_TASK}` alongside `OMP_PLACES=cores`, `OMP_PROC_BIND=true`, and `OMP_STACKSIZE=64M`, preventing thread oversubscription and OpenMP stack overflows on pinned cores.
- **GPU Note:** AutoLEI and XDS are **100% CPU-based**; do **not** request Gadi GPU queues (`gpuvolta` / `dgxa100`).

---

## 6. Round 2 (CellCorr), Round 3 (XDSRefine), Merge & SHELX

After inspecting Round 1's `xdsrunner.xlsx` and `phase_reports/phase_analysis_summary.txt`, follow AutoLEI's standard multi-round HPC progression:

> **Why Round 2 (`CellCorr`) and Round 3 (`XDSRefine`) are separate runs:** `CellCorr` updates `XDS.INP` with your target space group and unit cell while previous Round-1 P1 `XPARM.XDS`/`.LP` files remain on disk. Running `PARALLEL_MODE="xds"` (`USE_CELL_MODE=true`) first in **Round 2** regenerates symmetry-matched `XPARM.XDS`/`.LP` files before **Round 3** (`PARALLEL_MODE="refine"`) refines geometry/divergence/scale against them. Both `submit_pipeline.sh`, `autolei_gadi_allinone.pbs`, and `autolei-gadi` automatically block combining `CellCorr` with `refine`/`geometry` in the same job.

### Round 2: Apply CellCorr & Run Parallel Cell-Mode XDS

1. Update `config.env`:
   ```bash
   CELL_SG_NUMBER="14"
   CELL_CONSTANTS="10.5 12.2 15.8 90 98.4 90"
   PARALLEL_MODE="xds"
   USE_CELL_MODE=true
   ```
2. Submit Round 2 (applies `CellCorr` to all `XDS.INP`, runs multi-node `xds-run --cell`, and rebuilds `xdsrunner2.xlsx`):
   ```bash
   ./submit_pipeline.sh --apply-cell
   ```

### Round 3 (Optional): Parallel XDSRefine + Auto-Picker + Merge / Cluster / SHELX

Once Round 2 finishes and `xdsrunner2.xlsx` looks clean:

1. Update `config.env` (switch `PARALLEL_MODE="refine"` and enable your Stage 2 merge/cluster/SHELX steps):
   ```bash
   # Parallel XDSRefine (divergence, scale outliers, joint ED geometry) + XDS (--cell)
   PARALLEL_MODE="refine"
   USE_CELL_MODE=true
   REFINE_DIVERGENCE=true
   REFINE_SCALE="2.0"
   REFINE_GEOMETRY=true

   # Stage 2: Auto-filter xdsrunner2.xlsx -> xdspicker.xlsx, then merge, cluster, SHELX & SHELXT
   AUTO_FILTER_PICKER=true
   PICKER_MIN_ISA="3.0"
   PICKER_MIN_CC12="80"
   PICKER_SG="14"

   RUN_MERGE=true
   MERGE_FOLDER="merge"
   MERGE_ACCEPT_WARNINGS=true
   RUN_CLUSTER=true
   CLUSTER_DISTANCE="0.25"
   RUN_SHELX=true
   RUN_SHELXT=true
   ```
2. Submit Round 3 (**without** `--apply-cell`):
   ```bash
   ./submit_pipeline.sh
   ```
3. To re-run **Stage 2 alone** (e.g., tuning picker thresholds, `CLUSTER_DISTANCE`, or running `SHELXT` on a cluster subfolder like `MERGE_FOLDER="merge/dis1-cls1"` — note `cluster` already runs `merge` + SHELX export inside each `merge/dis1-cls*` folder):
   ```bash
   ./submit_pipeline.sh --stage2-only
   ```

---

## 7. Monitoring, SU Accounting & Troubleshooting

```bash
qstat -u $USER                 # Check queued/running jobs
qstat -xf <JOBID>              # Inspect CPU efficiency, peak RAM & JOBFS
nci_account -P <YOUR_PROJ>     # Check remaining quarterly SU allocation
tail -f /scratch/<YOUR_PROJ>/$USER/microed_project/pbs_logs/xds_parallel_*.log
```

| Symptom | Root Cause | Resolution |
|---|---|---|
| `qsub: Unknown queue` on `iointensive` | `iointensive` is a PBS resource (`-l iointensive=N`), not a `-q` queue | Use `PBS_QUEUE="normal"` (or `normalsr`) and set `USE_IOINTENSIVE=true`. |
| `No such file or directory: /scratch/...` | Missing `-l storage=...` PBS directive | Ensure `PBS_STORAGE` in `config.env` includes every mounted filesystem (`scratch/<proj>+gdata/<proj>`). |
| `ImportError: libEGL.so.1` / `libxcb` | Compute node lacks Qt GUI system libraries | Switch to `USE_SINGULARITY=true` using `autolei_gadi.def`. |
| `WorkspaceBusy` lock error | Stale `.autolei.lock` or concurrent jobs on same dir | Confirm no active job targets that folder, then recover `.autolei.lock`. |
| Some crystals fail XDS indexing | Normal in MicroED batches | With `CONTINUE_ON_DATASET_FAILURE=true`, good crystals proceed to Stage 2 while failed paths are recorded in `pbs_logs/failed_datasets_*.tsv`. |
| Dataset killed by `nci-parallel` | Exceeded `TASK_TIMEOUT_SEC` (default 1800 s) | Increase `TASK_TIMEOUT_SEC` and re-run only failed lines from `tasks.txt`. |
| `$'\r': command not found` | Windows CRLF endings transferred to Linux | Run `sed -i 's/\r$//' config.env *.sh *.pbs *.py autolei-gadi`. |
| `XSCALE` only uses 4 cores | AutoLEI hardcodes `MAXIMUM_NUMBER_OF_PROCESSORS=4` | Expected; keep `POST_NCPUS=8` in Stage 2 to save SU. |

> **Quality Note:** Before committing large Gadi SU allocations to production runs, ensure your installed AutoLEI version includes fixes for the Critical/High defects identified in the code review (especially the International vs. Hall space-group bug in `shelx_symm_ops.py` and the `DEXREF.LP` typo in `xds_refine.py`).

---

## 8. CLI Reference (`autolei-gadi`)

`autolei-gadi` (backed by `gadi_pbs_cli.py`) is a zero-dependency, pure-stdlib Python **3.9–3.15+** CLI tailored for plain SSH sessions on **Rocky Linux 8 / 9 / 10** and **NCI Gadi login nodes** (no X11/VDI required). The launcher auto-detects `python3` through `python3.15`..`python3.9` (falling back to `module load python3` on Gadi), persists defaults in `~/.config/autolei_gadi_cli.json`, validates Gadi queue/NUMA/storage constraints before submission, renders pure-ASCII topology & wave graphs, and executes PBS commands safely with `shell=False`.

> Running `./autolei-gadi` with no arguments opens the interactive `wizard` on a TTY (or prints `--help` when piped).

### Subcommands Overview

| Subcommand | Typical Invocation | Purpose |
|---|---|---|
| `wizard` | `./autolei-gadi wizard` | 4-step interactive prompt with validation, ASCII topology/wave preview, and submit / dry-run / write actions |
| `graph` | `./autolei-gadi graph -P xy12 --nodes 2 --datasets 36` | Displays pure-ASCII pipeline flow, per-node NUMA worker layout, and wave schedule without submitting |
| `validate` | `./autolei-gadi validate -P xy12 -q normalsr --nodes 2 --cores-per-task 13` | Checks queue, CPU divisibility, `jobfs` cap (400 GB/node), walltime, storage, and CellCorr syntax (exit `0` or `2`) |
| `render` | `./autolei-gadi render -P xy12 --nodes 2 -o run.pbs` | Outputs a patched LF-only `autolei_gadi_allinone.pbs` (or `config.env` under `--mode modular`) without running `qsub` |
| `submit` | `./autolei-gadi submit -P xy12 --nodes 2 [--dry-run] [-y]` | Validates, saves defaults, generates script/config, and submits via `qsub` (or `submit_pipeline.sh`) |
| `status` | `./autolei-gadi status [--user <u>] [--raw] [--no-graph]` | Queries `qstat -u`, prints an ASCII queue-state bar chart, and formats active jobs into a table |
| `inspect` | `./autolei-gadi inspect <JOBID>` | Runs `qstat -xf <JOBID>` for detailed CPU efficiency, peak memory, `jobfs`, and exit status |
| `cancel` | `./autolei-gadi cancel <JOBID> [-y]` | Safely deletes a queued/running job via `qdel` (prompts unless `-y`) |
| `su` | `./autolei-gadi su [-P <PROJ>]` | Displays NCI Gadi Service Unit (SU) allocation and balance via `nci_account` |
| `logs` | `./autolei-gadi logs [--latest] [--file <f>] [-n/--lines 80]` | Lists the 20 newest files in `LOG_DIR`, or tails the last `-n`/`--lines` lines of `--latest` / `--file` |
| `preset` | `./autolei-gadi preset {show\|save\|load} [path.json]` | Shows active defaults, exports a JSON preset, or loads a team JSON preset into `~/.config/autolei_gadi_cli.json` |

<details>
<summary><strong>Expand: Ready-to-Run CLI Recipes (Test, Round 1, Round 2, Round 3, Modular, Presets &amp; Monitoring)</strong></summary>

#### 1. Single-Node Sub-Node Pilot Test (`allinone` mode)
```bash
# Preview layout & dry-run first
./autolei-gadi submit -P xy12 -q express --subnode-cpus 12 --subnode-mem 48 \
  --cores-per-task 12 --walltime 00:30:00 --datasets 4 --dry-run

# Submit non-interactively
./autolei-gadi submit -P xy12 -q express --subnode-cpus 12 --subnode-mem 48 \
  --cores-per-task 12 --walltime 00:30:00 -y
```

#### 2. Round 1 Multi-Node Initial P1 XDS (+ Optional `iointensive` / `normalsr`)
```bash
# 2 x normal nodes (96 cores = 8 workers x 12 cores) with /iointensive NVMe staging
./autolei-gadi submit -P xy12 -q normal --nodes 2 --cores-per-task 12 \
  --walltime 02:00:00 --iointensive --iointensive-units 1 --fast-stage \
  --project-dir /scratch/xy12/$USER/microed_project --datasets 40

# 2 x normalsr Sapphire Rapids nodes (208 cores = 16 workers x 13 cores)
./autolei-gadi submit -P xy12 -q normalsr --nodes 2 --cores-per-task 13 \
  --walltime 02:00:00 --fast-stage --jobfs 250 --datasets 80
```

#### 3. Round 2 (CellCorr + Cell-Mode XDS) & Round 3 (XDSRefine + Merge + Cluster + SHELX/SHELXT)
```bash
# Round 2: Apply CellCorr and run multi-node cell-mode XDS (produces symmetry-matched XPARM.XDS + xdsrunner2.xlsx)
./autolei-gadi submit -P xy12 -q normal --nodes 2 --cores-per-task 12 \
  --project-dir /scratch/xy12/$USER/microed_project \
  --cell-corr --sg 14 --cell "10.5 12.2 15.8 90 98.4 90" \
  --parallel-mode xds --cell-mode \
  --save-script round2_cell_xds.pbs --dry-run

# Round 3 (after Round 2 completes): Parallel XDSRefine + Auto-Picker + Merge + Cluster + SHELX/SHELXT
./autolei-gadi submit -P xy12 -q normal --nodes 2 --cores-per-task 12 \
  --project-dir /scratch/xy12/$USER/microed_project \
  --no-cell-corr --parallel-mode refine --cell-mode \
  --auto-picker --picker-min-isa 3.0 --picker-min-cc12 80 --picker-sg 14 \
  --merge --accept-warnings --cluster --cluster-distance 0.25 \
  --shelx --shelxt \
  --save-script round3_refine_merge.pbs --dry-run
```

#### 4. Modular 3-Stage SU-Saving Mode & Dependency Chaining
```bash
# Modular Stage 0 Convert -> Stage 1 XDS -> Stage 2 Post-Merge
./autolei-gadi submit --mode modular --action with-convert \
  -P xy12 -q normal --nodes 4 --cores-per-task 12 --convert-format mrc --xds-generate

# Modular Round 2 (CellCorr + Cell-Mode XDS -> Stage 2)
./autolei-gadi submit --mode modular --action apply-cell \
  -P xy12 --sg 14 --cell "10.5 12.2 15.8 90 98.4 90" --parallel-mode xds --cell-mode

# Modular Round 3 (XDSRefine -> Stage 2 Merge/Cluster/SHELX) or Stage 2 only
./autolei-gadi submit --mode modular --action standard \
  -P xy12 --parallel-mode refine --cell-mode --merge --cluster --shelx
./autolei-gadi submit --mode modular --action stage2-only -P xy12 --merge --cluster --shelx

# Offline render & chain a custom PBS script after an existing job
./autolei-gadi render -P xy12 --nodes 2 -o stage_b.pbs
./autolei-gadi submit --mode custom --pbs-file stage_b.pbs --depend 12345678.gadi-pbs
```

#### 5. JSON Presets & Monitoring
```bash
./autolei-gadi submit -P xy12 -q normalsr --nodes 2 --cores-per-task 13 --save-preset team_normalsr.json --dry-run
./autolei-gadi preset load team_normalsr.json
./autolei-gadi status
./autolei-gadi inspect 12345678.gadi-pbs
./autolei-gadi su -P xy12
./autolei-gadi logs --latest -n 120
./autolei-gadi cancel 12345678.gadi-pbs
```

</details>

<details>
<summary><strong>Expand: Pure-ASCII Graph Output Previews (<code>graph</code> &amp; <code>status</code>)</strong></summary>

```text
$ ./autolei-gadi graph -P xy12 -q normal --nodes 2 --cores-per-task 12 --datasets 36

Pipeline Flow ([ON ] = active in this job, [off] = skipped):
  +----------------------+     +----------------------+     +======================+     +======================+
  | [off] Stage 0        | --> | [off] CellCorr       | --> | [ON ] Stage 1 MPI    | --> | [ON ] Stage 2        |
  | skipped              |     | skipped              |     | xds                  |     | xlsx,phase           |
  +----------------------+     +----------------------+     +======================+     +======================+

+-- Gadi Compute Topology: 2 x normal (96 CPUs, 380 GB RAM) -------------------+
| OpenMPI map: --map-by ppr:1:NUMA:PE=12  |  XDS: 1 job x 12 thr               |
| Node 0 [48c / 190GB max PBS mem]:                                            |
|   N0[############]W0  |  N1[############]W1                                  |
|   N2[############]W2  |  N3[############]W3                                  |
| Node 1 [48c / 190GB max PBS mem]:                                            |
|   N0[############]W4  |  N1[############]W5                                  |
|   N2[############]W6  |  N3[############]W7                                  |
| Storage: scratch/xy12+gdata/xy12 | direct /scratch                           |
| Fast Scratch: $PBS_JOBFS (200GB total, 100GB/node)                           |
| ---------------------------------------------------------------------------- |
| Estimated Workload Schedule (36 datasets / 8 workers -> 5 wave(s)):          |
|   Wave 1: [################################]   8/8 active                    |
|   Wave 2: [################################]   8/8 active                    |
|   Wave 3: [################################]   8/8 active                    |
|   Wave 4: [################################]   8/8 active                    |
|   Wave 5: [################................]   4/8 active (4 idle)           |
+------------------------------------------------------------------------------+
```

```text
$ ./autolei-gadi status
Queue State Graph (Total: 3 job(s)):
  H (Held   ) | ##########                     | 1
  Q (Queued ) | ##########                     | 1
  R (Running) | ##########                     | 1

JOB ID                 NAME                 USER         WALLTIME (ELAPSED)   STATE QUEUE
--------------------------------------------------------------------------------------------------
12345678.gadi-pbs      autolei_xds          jdoe         02:00:00 (00:18:42)  R     normal-exec
12345679.gadi-pbs      autolei_post         jdoe         01:00:00 (--)        H     normal-exec
12345680.gadi-pbs      autolei_s02          jdoe         02:00:00 (--)        Q     normalsr-exec
```

</details>

<details>
<summary><strong>Expand: Complete CLI Flag Reference (Grouped by Category)</strong></summary>

#### Resources, Queues & Fast Storage
| Flag | Description |
|---|---|
| `-P, --project <CODE>` | NCI project code; updates derived `/scratch` & `/g/data` paths unless `--no-sync-paths` is passed |
| `-q, --queue {normal\|express\|normalsr\|expresssr}` | Gadi compute queue (48 cores / 190 GB max PBS `mem` or 104 cores / 500 GB max PBS `mem`) |
| `-N, --job-name <NAME>` | PBS job name (default `autolei_gadi`) |
| `--nodes <N>` | Number of full compute nodes |
| `--subnode-cpus <C>`, `--subnode-mem <GB>` | Single-node sub-node test sizing in `allinone` mode (e.g., `12` CPUs / `48` GB) |
| `--cores-per-task <C>`, `--xds-max-job <J>` | Cores pinned per dataset (`NCORES_PER_TASK`) and XDS `MAXIMUM_NUMBER_OF_JOBS` (default `1`) |
| `--jobfs <GB>`, `--walltime <HH:MM:SS>` | Per-node `$PBS_JOBFS` (1–400 GB) and walltime (e.g., `02:00:00`) |
| `--storage <SPEC>` | PBS `-l storage=` specification (e.g., `scratch/xy12+gdata/xy12`) |
| `--iointensive` / `--no-iointensive`, `--iointensive-units <N>` | Toggle Gadi `-l iointensive=N` (`/iointensive` NVMe tier) and unit count |
| `--fast-stage` / `--no-fast-stage` | Stage individual dataset files to `$PBS_JOBFS` or `/iointensive` before running XDS |

#### Paths & Software Environment
| Flag | Description |
|---|---|
| `--project-dir <DIR>` | Experiment root on `/scratch` (also updates default `--settings-txt` and `--log-dir` if omitted) |
| `--settings-txt <FILE>`, `--log-dir <DIR>` | Path to `Input_parameters.txt` and PBS log directory |
| `--singularity` / `--no-singularity` | Switch between Singularity/Apptainer `.sif` container and native Python venv |
| `--venv <DIR>`, `--sif <FILE>`, `--xds-bin-dir <DIR>` | Paths to AutoLEI venv, `.sif` image, and XDS (`xds_par`, `xscale_par`, `xdsconv`) binaries |

#### AutoLEI Workflow Stage Toggles
| Flag | Description |
|---|---|
| `--convert` / `--no-convert`, `--convert-format {mrc\|emd\|nxs}` | Stage 0 raw frame conversion to SMV `.img` |
| `--xds-generate` / `--no-xds-generate` | Generate `XDS.INP` from `Input_parameters.txt` |
| `--cell-corr`, `--sg <1..230>`, `--cell "<a b c al be ga>"` | Apply space group & unit cell to all `XDS.INP` files via `CellCorr` |
| `--parallel-mode {xds\|geometry\|refine}`, `--cell-mode` | Select Stage 1 worker mode and toggle `--cell` (`xdsrunner2.xlsx`) |
| `--task-timeout <SEC>`, `--parallel` / `--no-parallel`, `--path-filter` / `--no-path-filter` | Per-dataset timeout (default `1800` s), toggle Stage 1, or toggle `.`/`!` folder filtering |
| `--refresh-excel` / `--no-refresh-excel`, `--phase-analyse` / `--no-phase-analyse`, `--phase-cutoff <F>`, `--compare-correct` | Toggle Stage 2 Excel rebuild and `phase-analyse` (default cutoff `0.40`) |
| `--auto-picker`, `--picker-min-isa`, `--picker-min-cc12`, `--picker-min-comp`, `--picker-sg` | Auto-filter `xdsrunner*.xlsx` into `xdspicker.xlsx` (`.bak` backup preserved) |
| `--cluster`, `--cluster-distance <F>` | Intensity correlation clustering (default distance `0.25`) |
| `--merge`, `--merge-folder <NAME>`, `--accept-warnings` | XSCALE merge into `--merge-folder` (default `merge`) |
| `--shelx`, `--shelxt` | SHELX export (`XDSCONV`) and optional `SHELXT` structure solution |

#### Submission Modes, Presets, Graphs & Monitoring Flags
| Flag | Description |
|---|---|
| `--mode {allinone\|modular\|custom}` | Single-file PBS (`allinone`), 3-stage pipeline (`modular`), or existing `.pbs` file (`custom`) |
| `--action {standard\|with-convert\|apply-cell\|stage2-only}` | Modular `submit_pipeline.sh` action (legacy `--with-convert` forms also accepted via `=`) |
| `--pbs-file <FILE>`, `--depend <JOBID>` | Custom `.pbs` path (`--mode custom`) and PBS `-W depend=afterok:<JOBID>` chaining (`allinone`/`custom`) |
| `--preset <JSON>`, `--datasets <N>`, `--no-graph` | Load JSON preset, estimate wave schedule for `N` datasets, or suppress ASCII diagrams |
| `submit`: `--dry-run`, `-y/--yes`, `--save-script <F>`, `--save-preset <JSON>` | Dry-run preview (does not overwrite default preset), skip prompt, pin script path, or save JSON preset |
| `render`: `-o/--output <F>`, `--force` | Write rendered LF script/config to disk or ignore validation errors |
| `status` / `logs` / `cancel` / `su` | `status`: `--user`, `--raw`, `--no-graph` · `logs`: `--dir`, `--file`, `--latest`, `-n/--lines` · `cancel`: `-y` · `su`: `-P` |

</details>
