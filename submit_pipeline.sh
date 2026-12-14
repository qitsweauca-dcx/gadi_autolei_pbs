#!/bin/bash
# ==============================================================================
# One-Command Launcher for NCI Gadi
# Usage:
#   ./submit_pipeline.sh                  # Stage 1 (Parallel XDS/Refine) -> Stage 2 (Post-Merge)
#   ./submit_pipeline.sh --with-convert   # Stage 0 (Convert) -> Stage 1 -> Stage 2
#   ./submit_pipeline.sh --apply-cell     # Run CellCorr first, then Stage 1 -> Stage 2
#   ./submit_pipeline.sh --stage2-only    # Submit Stage 2 (Post-Merge/Cluster/Merge/SHELX) only
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.env
source "${SCRIPT_DIR}/config.env"

PROJECT_DIR="${PROJECT_DIR%/}"

WITH_CONVERT=false
APPLY_CELL=false
STAGE2_ONLY=false

for arg in "$@"; do
  case "${arg}" in
    --with-convert) WITH_CONVERT=true ;;
    --apply-cell)   APPLY_CELL=true ;;
    --stage2-only)  STAGE2_ONLY=true ;;
    -h|--help)
      sed -n '2,9p' "$0"
      exit 0
      ;;
    *)
      echo "Unknown option: ${arg}" >&2
      exit 1
      ;;
  esac
done

# Validate mutually exclusive options
if [[ "${STAGE2_ONLY}" == "true" && ( "${WITH_CONVERT}" == "true" || "${APPLY_CELL}" == "true" ) ]]; then
  echo "ERROR: --stage2-only cannot be combined with --with-convert or --apply-cell." >&2
  exit 1
fi
if [[ "${WITH_CONVERT}" == "true" && "${APPLY_CELL}" == "true" ]]; then
  echo "ERROR: --with-convert (Round 1) and --apply-cell (Round 2) cannot be combined." >&2
  exit 1
fi

# Preflight validation before consuming queue time
if [[ "${PBS_PROJECT}" == "ab12" ]]; then
  echo "ERROR: Please replace placeholder PBS_PROJECT=\"ab12\" in config.env with your NCI project code." >&2
  exit 1
fi

if [[ "${PBS_QUEUE}" == "iointensive" || "${CONVERT_QUEUE}" == "iointensive" ]]; then
  echo "ERROR: On NCI Gadi, 'iointensive' is a PBS resource (-l iointensive=N), not a queue." >&2
  echo "Set PBS_QUEUE=\"normal\" (or \"normalsr\") and USE_IOINTENSIVE=true in config.env." >&2
  exit 1
fi

# Validate PBS_QUEUE against official NCI Gadi compute queues (https://opus.nci.org.au/)
# Note: Gadi caps requestable PBS mem per node at 190GB (normal/express, 192GB phys)
# and 500GB (normalsr/expresssr, 512GiB phys) to reserve OS overhead.
case "${PBS_QUEUE}" in
  normal)
    CORES_PER_NODE=48
    MEM_PER_NODE_GB=190
    MAX_NODES=432
    ;;
  express)
    CORES_PER_NODE=48
    MEM_PER_NODE_GB=190
    MAX_NODES=66
    ;;
  normalsr)
    CORES_PER_NODE=104
    MEM_PER_NODE_GB=500
    MAX_NODES=100
    ;;
  expresssr)
    CORES_PER_NODE=104
    MEM_PER_NODE_GB=500
    MAX_NODES=20
    ;;
  *)
    echo "ERROR: Unsupported Gadi compute queue '${PBS_QUEUE}' in config.env." >&2
    echo "Choose one of: normal (48c/190GB, max 432 nodes), express (48c/190GB, max 66 nodes), normalsr (104c/500GB, max 100 nodes), expresssr (104c/500GB, max 20 nodes)." >&2
    exit 1
    ;;
esac

if [[ ! -d "${PROJECT_DIR}" ]]; then
  echo "ERROR: PROJECT_DIR does not exist: ${PROJECT_DIR}" >&2
  exit 1
fi
mkdir -p "${LOG_DIR}"
RUN_STAMP="$(date +%Y%m%d_%H%M%S)"

if [[ "${STAGE2_ONLY}" == "true" ]]; then
  echo "Submitting Stage 2 only: ${POST_NCPUS} cores, ${POST_MEM} on queue '${PBS_QUEUE}'..."
  JOB2=$(qsub \
    -P "${PBS_PROJECT}" \
    -q "${PBS_QUEUE}" \
    -l "ncpus=${POST_NCPUS},mem=${POST_MEM},jobfs=${POST_JOBFS},walltime=${WALLTIME_POST},storage=${PBS_STORAGE}" \
    -v "AUTOLEI_SCRIPT_DIR=${SCRIPT_DIR}" \
    -o "${LOG_DIR}/post_merge_${RUN_STAMP}.log" \
    "${SCRIPT_DIR}/03_gadi_post_merge.pbs")
  echo "  -> Stage 2 Job ID: ${JOB2}"
  exit 0
fi

case "${PARALLEL_MODE}" in
  xds|geometry|refine) ;;
  *)
    echo "ERROR: Invalid PARALLEL_MODE '${PARALLEL_MODE}' in config.env. Expected 'xds', 'geometry', or 'refine'." >&2
    exit 1
    ;;
esac

if (( NODES < 1 || NODES > MAX_NODES )); then
  echo "ERROR: NODES (${NODES}) for queue '${PBS_QUEUE}' must be between 1 and ${MAX_NODES} (official NCI Gadi limit)." >&2
  exit 1
fi

TOTAL_NCPUS=$(( NODES * CORES_PER_NODE ))

# Validate WALLTIME_XDS against NCI Gadi official walltime-by-core-count tiers (10# avoids octal on 08/09)
if [[ ! "${WALLTIME_XDS}" =~ ^([0-9]{1,3}):([0-5][0-9]):([0-5][0-9])$ ]]; then
  echo "ERROR: WALLTIME_XDS (${WALLTIME_XDS}) must use HH:MM:SS format with MM and SS in 00-59." >&2
  exit 1
fi
WT_SEC=$(( 10#${BASH_REMATCH[1]} * 3600 + 10#${BASH_REMATCH[2]} * 60 + 10#${BASH_REMATCH[3]} ))
if (( WT_SEC <= 0 )); then
  echo "ERROR: WALLTIME_XDS (${WALLTIME_XDS}) must be greater than 00:00:00." >&2
  exit 1
fi
MAX_WT_HR=48
case "${PBS_QUEUE}" in
  normal)
    if (( TOTAL_NCPUS <= 672 )); then MAX_WT_HR=48
    elif (( TOTAL_NCPUS <= 1440 )); then MAX_WT_HR=24
    elif (( TOTAL_NCPUS <= 2976 )); then MAX_WT_HR=10
    else MAX_WT_HR=5; fi
    ;;
  express)
    if (( TOTAL_NCPUS <= 480 )); then MAX_WT_HR=24
    else MAX_WT_HR=5; fi
    ;;
  normalsr)
    if (( TOTAL_NCPUS <= 1040 )); then MAX_WT_HR=48
    elif (( TOTAL_NCPUS <= 2080 )); then MAX_WT_HR=24
    elif (( TOTAL_NCPUS <= 4160 )); then MAX_WT_HR=10
    else MAX_WT_HR=5; fi
    ;;
  expresssr)
    if (( TOTAL_NCPUS <= 1040 )); then MAX_WT_HR=24
    else MAX_WT_HR=5; fi
    ;;
esac
if (( WT_SEC > MAX_WT_HR * 3600 )); then
  echo "ERROR: WALLTIME_XDS (${WALLTIME_XDS}) exceeds NCI Gadi '${PBS_QUEUE}' limit of ${MAX_WT_HR}:00:00 for ${TOTAL_NCPUS} cores." >&2
  exit 1
fi

if (( CORES_PER_NODE % NCORES_PER_TASK != 0 )); then
  echo "ERROR: NCORES_PER_TASK (${NCORES_PER_TASK}) must evenly divide CORES_PER_NODE (${CORES_PER_NODE}) for queue '${PBS_QUEUE}'." >&2
  exit 1
fi

if (( XDS_MAX_JOB < 1 || XDS_MAX_JOB > NCORES_PER_TASK )); then
  echo "ERROR: XDS_MAX_JOB (${XDS_MAX_JOB}) must be between 1 and NCORES_PER_TASK (${NCORES_PER_TASK})." >&2
  exit 1
fi

# Validate per-node jobfs limit (1-400GB/node) and multiply by NODES for Gadi's multi-node -l jobfs=
if [[ ! "${JOBFS_XDS}" =~ ^([0-9]+)[Gg][Bb]$ ]]; then
  echo "ERROR: JOBFS_XDS (${JOBFS_XDS}) must use '<N>GB' format (e.g., '100GB', per-node cap 400GB)." >&2
  exit 1
fi
JOBFS_PER_NODE="${BASH_REMATCH[1]}"
if (( JOBFS_PER_NODE < 1 || JOBFS_PER_NODE > 400 )); then
  echo "ERROR: JOBFS_XDS (${JOBFS_XDS}) must be between 1GB and 400GB per node on Gadi." >&2
  echo "Tip: Keep JOBFS_XDS <= 400GB/node, or enable USE_IOINTENSIVE=true for larger ephemeral NVMe staging." >&2
  exit 1
fi
TOTAL_JOBFS="$(( NODES * JOBFS_PER_NODE ))GB"

# Optional Stage 0: Raw Image Conversion (MRC / EMD / NXS -> SMV)
STAGE1_DEP=()
if [[ "${WITH_CONVERT}" == "true" ]]; then
  case "${CONVERT_QUEUE}" in
    normal|express|normalsr|expresssr) ;;
    *)
      echo "ERROR: Unsupported CONVERT_QUEUE '${CONVERT_QUEUE}' in config.env. Choose one of: normal, express, normalsr, expresssr." >&2
      exit 1
      ;;
  esac
  if [[ "${CONVERT_GENERATE_XDS}" == "true" && ! -f "${SETTINGS_TXT}" ]]; then
    echo "ERROR: CONVERT_GENERATE_XDS=true but SETTINGS_TXT not found: ${SETTINGS_TXT}" >&2
    exit 1
  fi
  STAGE0_RES="ncpus=${CONVERT_NCPUS},mem=${CONVERT_MEM},jobfs=${CONVERT_JOBFS},walltime=${WALLTIME_CONVERT},storage=${PBS_STORAGE}"
  if [[ "${CONVERT_USE_IOINTENSIVE}" == "true" ]]; then
    STAGE0_RES="${STAGE0_RES},iointensive=1"
  fi
  echo "Submitting Stage 0 (Convert ${CONVERT_FORMAT}): ${CONVERT_NCPUS} cores, ${CONVERT_MEM} on queue '${CONVERT_QUEUE}'..."
  JOB0=$(qsub \
    -P "${PBS_PROJECT}" \
    -q "${CONVERT_QUEUE}" \
    -l "${STAGE0_RES}" \
    -v "AUTOLEI_SCRIPT_DIR=${SCRIPT_DIR}" \
    -o "${LOG_DIR}/convert_${CONVERT_FORMAT}_${RUN_STAMP}.log" \
    "${SCRIPT_DIR}/00_gadi_convert.pbs")
  echo "  -> Stage 0 Job ID: ${JOB0}"
  STAGE1_DEP=(-W "depend=afterok:${JOB0}")
else
  if [[ "${APPLY_CELL}" == "true" ]]; then
    if [[ "${PARALLEL_MODE}" != "xds" ]]; then
      echo "ERROR: Cannot combine --apply-cell with PARALLEL_MODE=\"${PARALLEL_MODE}\" in the same run." >&2
      echo "Why: CellCorr updates XDS.INP but leaves Round-1 P1 XPARM.XDS/.LP files on disk; ed_refine_geo.py would read the stale P1 XPARM.XDS and overwrite UNIT_CELL_CONSTANTS back to P1." >&2
      echo "Fix: Run Round 2 with PARALLEL_MODE=\"xds\" and USE_CELL_MODE=true (--apply-cell), then run Round 3 with PARALLEL_MODE=\"refine\" (without --apply-cell)." >&2
      exit 1
    fi
    if [[ "${USE_CELL_MODE}" != "true" ]]; then
      echo "WARNING: --apply-cell was requested while USE_CELL_MODE=false (Round 2 normally sets USE_CELL_MODE=true so xdsrunner2.xlsx is written)." >&2
    fi
    bash "${SCRIPT_DIR}/02b_apply_cell_corr.sh"
  fi
  if [[ ! -s "${TASKS_FILE}" ]]; then
    echo "tasks.txt not found; running 01_prepare_tasks.sh ..."
    bash "${SCRIPT_DIR}/01_prepare_tasks.sh"
  fi
fi

TOTAL_MEM="$(( NODES * MEM_PER_NODE_GB ))GB"
STAGE1_RES="ncpus=${TOTAL_NCPUS},mem=${TOTAL_MEM},jobfs=${TOTAL_JOBFS},walltime=${WALLTIME_XDS},storage=${PBS_STORAGE}"
if [[ "${USE_IOINTENSIVE}" == "true" ]]; then
  STAGE1_RES="${STAGE1_RES},iointensive=${IOINTENSIVE_UNITS}"
fi

echo "Submitting Stage 1 (${PARALLEL_MODE}): ${NODES} node(s) = ${TOTAL_NCPUS} cores, ${TOTAL_MEM}, jobfs=${TOTAL_JOBFS} (${JOBFS_PER_NODE}GB/node) on queue '${PBS_QUEUE}' (iointensive=${USE_IOINTENSIVE})..."
JOB1=$(qsub \
  -P "${PBS_PROJECT}" \
  -q "${PBS_QUEUE}" \
  -l "${STAGE1_RES}" \
  ${STAGE1_DEP[@]+"${STAGE1_DEP[@]}"} \
  -v "AUTOLEI_SCRIPT_DIR=${SCRIPT_DIR}" \
  -o "${LOG_DIR}/xds_parallel_${RUN_STAMP}.log" \
  "${SCRIPT_DIR}/02_gadi_xds_parallel.pbs")

echo "  -> Stage 1 Job ID: ${JOB1}"

echo "Submitting Stage 2 (Post-Merge, depends on afterok:${JOB1}): ${POST_NCPUS} cores, ${POST_MEM}..."
JOB2=$(qsub \
  -P "${PBS_PROJECT}" \
  -q "${PBS_QUEUE}" \
  -l "ncpus=${POST_NCPUS},mem=${POST_MEM},jobfs=${POST_JOBFS},walltime=${WALLTIME_POST},storage=${PBS_STORAGE}" \
  -W "depend=afterok:${JOB1}" \
  -v "AUTOLEI_SCRIPT_DIR=${SCRIPT_DIR}" \
  -o "${LOG_DIR}/post_merge_${RUN_STAMP}.log" \
  "${SCRIPT_DIR}/03_gadi_post_merge.pbs")

echo "  -> Stage 2 Job ID: ${JOB2}"
echo ""
echo "Monitor jobs with:"
echo "  qstat -u ${USER}"
echo "  qstat -xf ${JOB1}"
