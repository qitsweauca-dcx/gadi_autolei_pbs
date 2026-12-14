#!/bin/bash
# ==============================================================================
# Helper (Run on Gadi Login Node): Apply Unit-Cell & Space-Group Correction
# Equivalent to AutoLEI GUI "CellCorr" page before Round-2 XDS / XDSRefine
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.env
source "${SCRIPT_DIR}/config.env"

PROJECT_DIR="${PROJECT_DIR%/}"

if [[ -z "${CELL_SG_NUMBER}" || -z "${CELL_CONSTANTS}" ]]; then
  echo "ERROR: Set CELL_SG_NUMBER and CELL_CONSTANTS in config.env first." >&2
  echo "Example:" >&2
  echo '  CELL_SG_NUMBER="14"' >&2
  echo '  CELL_CONSTANTS="10.5 12.2 15.8 90 98.4 90"' >&2
  exit 1
fi

CELL_TMP="$(mktemp -d "${TMPDIR:-/tmp}/autolei_cell_XXXXXX")"
trap 'rm -rf "${CELL_TMP}"' EXIT
mkdir -p "${CELL_TMP}/config" "${CELL_TMP}/data"

export AUTOLEI_CONFIG_HOME="${CELL_TMP}/config"
export AUTOLEI_DATA_HOME="${CELL_TMP}/data"
export QT_QPA_PLATFORM=offscreen
export MPLBACKEND=Agg
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export NUMEXPR_NUM_THREADS=1
export PATH="${XDS_BIN_DIR}:${PATH}"

PF_PY="False"
if [[ "${PATH_FILTER}" == "true" ]]; then
  PF_PY="True"
fi

run_py() {
  if [[ "${USE_SINGULARITY}" == "true" ]]; then
    export SINGULARITY_CACHEDIR="${CELL_TMP}/singularity_cache"
    mkdir -p "${SINGULARITY_CACHEDIR}"
    module load "${MODULE_SINGULARITY}"
    singularity exec --bind "/scratch,/g/data,${CELL_TMP}" \
      --env "QT_QPA_PLATFORM=offscreen" \
      --env "MPLBACKEND=Agg" \
      --env "OMP_NUM_THREADS=1" \
      --env "OPENBLAS_NUM_THREADS=1" \
      --env "MKL_NUM_THREADS=1" \
      --env "NUMEXPR_NUM_THREADS=1" \
      --env "AUTOLEI_CONFIG_HOME=${AUTOLEI_CONFIG_HOME}" \
      --env "AUTOLEI_DATA_HOME=${AUTOLEI_DATA_HOME}" \
      --env "PREPEND_PATH=${XDS_BIN_DIR}" \
      "${SIF_IMAGE}" python3 - "$@"
  else
    module unload python3 >/dev/null 2>&1 || true
    module load "${MODULE_PYTHON}"
    # shellcheck disable=SC1091
    source "${AUTOLEI_VENV}/bin/activate"
    python3 - "$@"
  fi
}

run_py "${PROJECT_DIR}" "${CELL_SG_NUMBER}" "${CELL_CONSTANTS}" "${PF_PY}" <<'PYEOF'
import sys
from autolei.workflows import XDSBatchWorkflow

project_dir, sg_num, cell_str, pf_str = sys.argv[1:5]
wf = XDSBatchWorkflow(path_filter=(pf_str == "True"))
cell_file = wf.write_cell_information(project_dir, sg_num, cell_str)
print("Wrote:", cell_file)
updated = wf.apply_cell_information(project_dir)
print(f"Applied cell correction to {len(updated)} XDS.INP file(s).")
PYEOF

echo 'Done. Next (Round 2): set USE_CELL_MODE=true and PARALLEL_MODE="xds" in config.env, then run ./submit_pipeline.sh (run PARALLEL_MODE="refine" only in Round 3 after cell-mode XDS completes).'
