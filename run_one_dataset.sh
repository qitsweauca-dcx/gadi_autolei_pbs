#!/bin/bash
# ==============================================================================
# Worker Script invoked by nci-parallel for ONE XDS dataset directory
# Supports PARALLEL_MODE: "xds" | "geometry" | "refine"
# Usage: run_one_dataset.sh <DATASET_DIR> <CONFIG_ENV_PATH>
# ==============================================================================
set -euo pipefail

DATASET_DIR="$1"
CONFIG_FILE="$2"

# shellcheck source=config.env
source "${CONFIG_FILE}"

XDS_PROCS_PER_JOB=$(( NCORES_PER_TASK / XDS_MAX_JOB ))
if (( XDS_PROCS_PER_JOB < 1 )); then
  XDS_PROCS_PER_JOB=1
fi

ulimit -s unlimited 2>/dev/null || true

WORKER_OMP_THREADS="${XDS_PROCS_PER_JOB}"
if [[ "${PARALLEL_MODE:-xds}" == "geometry" ]]; then
  WORKER_OMP_THREADS=1
fi

export QT_QPA_PLATFORM=offscreen
export MPLBACKEND=Agg
export OMP_NUM_THREADS="${WORKER_OMP_THREADS}"
export OMP_STACKSIZE="64M"
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export NUMEXPR_NUM_THREADS=1
# Pin OpenMP threads 1-to-1 onto cores inside the rank's NUMA cpuset when running
# 1 XDS job per worker; for XDS_MAX_JOB > 1 keep unbound to avoid core overlap.
if (( XDS_MAX_JOB == 1 )) && [[ "${PARALLEL_MODE:-xds}" != "geometry" ]]; then
  export OMP_PLACES=cores
  export OMP_PROC_BIND=true
else
  unset OMP_PLACES 2>/dev/null || true
  export OMP_PROC_BIND=false
fi
if [[ "${USE_SINGULARITY}" != "true" && -d "${AUTOLEI_VENV}/bin" ]]; then
  export PATH="${AUTOLEI_VENV}/bin:${PATH}"
fi
export PATH="${XDS_BIN_DIR}:${PATH}"

# Choose fast ephemeral scratch tier: /iointensive (if enabled & mounted) or node-local $PBS_JOBFS
RANK_ID="${OMPI_COMM_WORLD_RANK:-$$}"
if [[ "${USE_IOINTENSIVE}" == "true" && -d "/iointensive" ]]; then
  FAST_BASE="/iointensive/autolei_${PBS_JOBID:-local}"
  mkdir -p "${FAST_BASE}"
else
  if [[ "${USE_IOINTENSIVE}" == "true" ]]; then
    echo "[Rank ${RANK_ID}] WARNING: USE_IOINTENSIVE=true but /iointensive is not mounted; falling back to \$PBS_JOBFS." >&2
  fi
  FAST_BASE="${PBS_JOBFS:-/tmp}"
fi

RANK_TMP="${FAST_BASE}/rank_${RANK_ID}_$$"
mkdir -p "${RANK_TMP}/config" "${RANK_TMP}/data" "${RANK_TMP}/singularity_cache"
export SINGULARITY_CACHEDIR="${RANK_TMP}/singularity_cache"
FAIL_SHARD="${LOG_DIR}/failed_${PBS_JOBID:-local}_r${RANK_ID}.tsv"

cleanup() {
  rm -rf "${RANK_TMP}"
}
on_signal() {
  local sig_rc="$1"
  mkdir -p "${LOG_DIR}" 2>/dev/null || true
  printf '%s\trc=%d\tmode=%s\n' "${DATASET_DIR}" "${sig_rc}" "${PARALLEL_MODE:-xds}" >> "${FAIL_SHARD}" 2>/dev/null || true
  cleanup
  exit "${sig_rc}"
}
trap cleanup EXIT
trap 'on_signal 143' TERM
trap 'on_signal 130' INT

export AUTOLEI_CONFIG_HOME="${RANK_TMP}/config"
export AUTOLEI_DATA_HOME="${RANK_TMP}/data"
export AUTOLEI_SETTINGS="${RANK_TMP}/setting.ini"

cat > "${AUTOLEI_SETTINGS}" <<EOF
[General]
window_scaling = False
multi-process = True
max_core = ${NCORES_PER_TASK}
path_filter = ${PATH_FILTER}

[XDSInput]
max_core = ${XDS_PROCS_PER_JOB}
max_job = ${XDS_MAX_JOB}
use_relative_path = True

[XDSRunner]
use_short_path = True
engine_hkl_analysis = SU
rerun_failed = False
rerun_strategy = basic

[Cluster]
cell_cluster_distance = ${PHASE_CUTOFF}
EOF

BIND_PATHS="/scratch,/g/data,${FAST_BASE}"
if [[ -n "${PBS_JOBFS:-}" && "${FAST_BASE}" != "${PBS_JOBFS}" ]]; then
  BIND_PATHS="${BIND_PATHS},${PBS_JOBFS}"
fi

run_exec() {
  if [[ "${USE_SINGULARITY}" == "true" ]]; then
    local omp_flags=(
      --env "OMP_NUM_THREADS=${WORKER_OMP_THREADS}"
      --env "OMP_STACKSIZE=${OMP_STACKSIZE}"
      --env "OMP_PROC_BIND=${OMP_PROC_BIND}"
      --env "OPENBLAS_NUM_THREADS=1"
      --env "MKL_NUM_THREADS=1"
      --env "NUMEXPR_NUM_THREADS=1"
    )
    if [[ -n "${OMP_PLACES:-}" ]]; then
      omp_flags+=(--env "OMP_PLACES=${OMP_PLACES}")
    fi
    singularity exec \
      --bind "${BIND_PATHS}" \
      --env "QT_QPA_PLATFORM=offscreen" \
      --env "MPLBACKEND=Agg" \
      "${omp_flags[@]}" \
      --env "AUTOLEI_CONFIG_HOME=${AUTOLEI_CONFIG_HOME}" \
      --env "AUTOLEI_DATA_HOME=${AUTOLEI_DATA_HOME}" \
      --env "AUTOLEI_SETTINGS=${AUTOLEI_SETTINGS}" \
      --env "PREPEND_PATH=${XDS_BIN_DIR}" \
      "${SIF_IMAGE}" "$@"
  else
    "$@"
  fi
}

# Keep XDS.INP thread counts aligned with pinned Gadi cores (multi-keyword safe)
sync_xds_threads() {
  local target_dir="$1"
  [[ "${SYNC_XDS_THREADS}" == "true" ]] || return 0
  run_exec python3 - "${target_dir}" "${XDS_MAX_JOB}" "${XDS_PROCS_PER_JOB}" <<'PYEOF'
import re, sys
from pathlib import Path
from autolei.core.xds_document import atomic_write_xds_document, read_xds_text, replace_value

target_dir, max_jobs, max_procs = sys.argv[1:4]
xds_inp = Path(target_dir) / "XDS.INP"
if not xds_inp.is_file():
    raise SystemExit(0)

text = read_xds_text(xds_inp, encoding="utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")
norm_re = re.compile(r"\b(MAXIMUM_NUMBER_OF_(?:JOBS|PROCESSORS))\s*=", re.IGNORECASE)
lines = [norm_re.sub(r"\1=", ln) for ln in text.splitlines(True)]
lines = replace_value(lines, "MAXIMUM_NUMBER_OF_JOBS", [max_jobs])
lines = replace_value(lines, "MAXIMUM_NUMBER_OF_PROCESSORS", [max_procs])
atomic_write_xds_document(xds_inp, lines, encoding="utf-8", errors="replace")
PYEOF
}

run_dataset_mode() {
  local target_dir="$1"
  local mode="${PARALLEL_MODE:-xds}"

  sync_xds_threads "${target_dir}"

  case "${mode}" in
    geometry)
      run_exec autolei-process --json geometry "${target_dir}" \
        > "${target_dir}/autolei_geometry.json"
      ;;
    refine)
      run_exec python3 - "${target_dir}" "${REFINE_DIVERGENCE}" "${REFINE_SCALE}" "${REFINE_GEOMETRY}" "${REFINE_BEAM_CENTRE}" "${REFINE_INDEX}" "${REFINE_RESOLUTION}" <<'PYEOF'
import json, os, sys
from autolei.src.xds_refine import refine_file

target_dir, div_s, scale_s, geo_s, bc_s, idx_s, reso_s = sys.argv[1:8]
def parse_bool(v): return str(v).strip().lower() in ("1", "true", "yes")
def parse_opt_float(v):
    s = str(v).strip().lower()
    return False if s in ("", "false", "none", "0") else float(s)
def parse_opt_reso(v):
    s = str(v).strip()
    if s.lower() in ("", "false", "none"):
        return False
    parts = s.split()
    if len(parts) != 2:
        raise SystemExit(f"ERROR: REFINE_RESOLUTION must be two bounds 'low high' (e.g., '20 0.8'), got: {s!r}")
    return f"{float(parts[0]):g} {float(parts[1]):g}"

xds_inp = os.path.join(target_dir, "XDS.INP")

params = {
    "divergence": parse_bool(div_s),
    "scale": parse_opt_float(scale_s),
    "geometry": parse_bool(geo_s),
    "beam_centre": parse_bool(bc_s),
    "index": parse_opt_float(idx_s),
    "resolution": parse_opt_reso(reso_s),
}
reasons = []
ok = refine_file(xds_inp, params, failure_reasons=reasons)
with open(os.path.join(target_dir, "autolei_refine_prep.json"), "w", encoding="utf-8") as fh:
    json.dump({"ok": ok, "params": params, "reasons": reasons}, fh, indent=2)
if not ok:
    sys.stderr.write(f"Refine skipped/failed for {target_dir}: {reasons}\n")
    sys.exit(1)
PYEOF
      sync_xds_threads "${target_dir}"
      run_exec autolei-process --json xds-run "${target_dir}" --no-excel --cell \
        > "${target_dir}/autolei_run.json"
      ;;
    xds)
      local cell_flag=()
      if [[ "${USE_CELL_MODE}" == "true" ]]; then
        cell_flag+=(--cell)
      fi
      run_exec autolei-process --json xds-run "${target_dir}" --no-excel ${cell_flag[@]+"${cell_flag[@]}"} \
        > "${target_dir}/autolei_run.json"
      ;;
    *)
      echo "ERROR: Invalid PARALLEL_MODE '${mode}'. Expected 'xds', 'geometry', or 'refine'." >&2
      return 2
      ;;
  esac
}

sync_stage_back() {
  local stage_xds="$1"
  local dest_xds="$2"
  # Copy logs/outputs back even on failure, excluding raw images and transient writer lock
  rsync -a --exclude='*.img' --exclude='*.IMG' --exclude='.autolei-writer.lock' "${stage_xds}/" "${dest_xds}/"
  # Remove stale previous-round outputs on /scratch if AutoLEI archived them away inside stage_xds
  local artifact
  for artifact in XDS_ASCII.HKL CORRECT.LP STATISTICS.JSON GXPARM.XDS XPARM.XDS INTEGRATE.HKL INTEGRATE.LP SPOT.XDS IDXREF.LP INIT.LP DEFPIX.LP XYCORR.LP COLSPOT.LP; do
    if [[ ! -e "${stage_xds}/${artifact}" && -e "${dest_xds}/${artifact}" ]]; then
      rm -f "${dest_xds}/${artifact}"
    fi
  done
}

echo "[Rank ${RANK_ID} @ $(hostname)] Starting (${PARALLEL_MODE:-xds}, jobs=${XDS_MAX_JOB}x${XDS_PROCS_PER_JOB}t): ${DATASET_DIR}"
START_TS="$(date +%s)"
RC=0

if [[ "${USE_FAST_STAGE}" == "true" ]]; then
  XDS_INP_FILE="${DATASET_DIR}/XDS.INP"
  REL_IMG_DIR=""
  if [[ -f "${XDS_INP_FILE}" ]]; then
    REL_IMG_DIR="$(run_exec python3 - "${XDS_INP_FILE}" <<'PYEOF'
import os, re, sys
from pathlib import Path
text = Path(sys.argv[1]).read_text(encoding="utf-8", errors="replace")
for line in text.splitlines():
    stripped = line.lstrip()
    if stripped.startswith("!"):
        continue
    m = re.match(r"^NAME_TEMPLATE_OF_DATA_FRAMES\s*=\s*([^!\r\n]+)", stripped, re.IGNORECASE)
    if m:
        val = m.group(1).strip().split()[0]
        d = os.path.normpath(os.path.dirname(val))
        if d.startswith(".."):
            print(d)
        break
PYEOF
    )"
  fi

  if [[ -n "${REL_IMG_DIR}" ]]; then
    # Count leading '..' hops so relative paths like ../data or ../SMV/data or ../../img work without copying sibling crystals
    HOPS=0
    tmp_rel="${REL_IMG_DIR}"
    while [[ "${tmp_rel}" == ".." || "${tmp_rel}" == ../* ]]; do
      HOPS=$((HOPS + 1))
      if [[ "${tmp_rel}" == ".." ]]; then
        tmp_rel=""
      else
        tmp_rel="${tmp_rel#../}"
      fi
    done
    STAGE_XDS="${RANK_TMP}/stage"
    for ((h = 1; h <= HOPS; h++)); do
      STAGE_XDS="${STAGE_XDS}/d${h}"
    done
    STAGE_XDS="${STAGE_XDS}/$(basename "${DATASET_DIR}")"
    mkdir -p "${STAGE_XDS}"

    SRC_IMG_DIR="$(cd "${DATASET_DIR}" && cd "${REL_IMG_DIR}" 2>/dev/null && pwd || true)"
    if [[ -n "${SRC_IMG_DIR}" && -d "${SRC_IMG_DIR}" ]]; then
      STAGE_IMG_DIR="$(cd "${STAGE_XDS}" && mkdir -p "${REL_IMG_DIR}" && cd "${REL_IMG_DIR}" && pwd)"
      rsync -a --exclude='*/' "${SRC_IMG_DIR}/" "${STAGE_IMG_DIR}/"
    fi
    rsync -a "${DATASET_DIR}/" "${STAGE_XDS}/"
    set +e
    run_dataset_mode "${STAGE_XDS}"
    RC=$?
    set -e
    sync_stage_back "${STAGE_XDS}" "${DATASET_DIR}"
  else
    STAGE_DIR="${RANK_TMP}/dataset"
    mkdir -p "${STAGE_DIR}"
    rsync -a "${DATASET_DIR}/" "${STAGE_DIR}/"
    set +e
    run_dataset_mode "${STAGE_DIR}"
    RC=$?
    set -e
    sync_stage_back "${STAGE_DIR}" "${DATASET_DIR}"
  fi
else
  set +e
  run_dataset_mode "${DATASET_DIR}"
  RC=$?
  set -e
fi

END_TS="$(date +%s)"
if [[ "${RC}" -ne 0 ]]; then
  echo "[Rank ${RANK_ID} @ $(hostname)] FAILED (rc=${RC}) ${DATASET_DIR} in $((END_TS - START_TS))s" >&2
  mkdir -p "${LOG_DIR}"
  printf '%s\trc=%d\tmode=%s\n' "${DATASET_DIR}" "${RC}" "${PARALLEL_MODE:-xds}" >> "${FAIL_SHARD}"
  if [[ "${CONTINUE_ON_DATASET_FAILURE}" == "true" ]]; then
    exit 0
  fi
  exit "${RC}"
fi

echo "[Rank ${RANK_ID} @ $(hostname)] Finished ${DATASET_DIR} in $((END_TS - START_TS))s"
