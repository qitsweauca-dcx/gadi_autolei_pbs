#!/bin/bash
# ==============================================================================
# Step 1 (Login Node or Stage 0): Discover XDS.INP datasets & generate tasks.txt
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.env
source "${SCRIPT_DIR}/config.env"

PROJECT_DIR="${PROJECT_DIR%/}"
if [[ ! -d "${PROJECT_DIR}" ]]; then
  echo "ERROR: PROJECT_DIR does not exist: ${PROJECT_DIR}" >&2
  exit 1
fi
mkdir -p "${LOG_DIR}"

WORKER_SCRIPT="${SCRIPT_DIR}/run_one_dataset.sh"
[[ -x "${WORKER_SCRIPT}" ]] || chmod +x "${WORKER_SCRIPT}"

# POSIX single-quote helper (Bash 4.3+ / 5.x safe for paths containing single quotes)
sh_quote() {
  local s="$1"
  local sq="'"
  local rep="'\\''"
  printf "'%s'" "${s//"$sq"/$rep}"
}

# Optional: generate XDS.INP files if --generate is passed
if [[ "${1:-}" == "--generate" ]]; then
  if [[ ! -f "${SETTINGS_TXT}" ]]; then
    echo "ERROR: SETTINGS_TXT not found: ${SETTINGS_TXT}" >&2
    exit 1
  fi
  echo "[1/2] Generating XDS.INP files from ${SETTINGS_TXT} ..."
  GEN_TMP="$(mktemp -d "${TMPDIR:-/tmp}/autolei_gen_XXXXXX")"
  trap 'rm -rf "${GEN_TMP}"' EXIT
  mkdir -p "${GEN_TMP}/config" "${GEN_TMP}/data"

  XDS_PROCS_PER_JOB=$(( NCORES_PER_TASK / XDS_MAX_JOB ))
  if (( XDS_PROCS_PER_JOB < 1 )); then
    XDS_PROCS_PER_JOB=1
  fi

  export AUTOLEI_CONFIG_HOME="${GEN_TMP}/config"
  export AUTOLEI_DATA_HOME="${GEN_TMP}/data"
  export AUTOLEI_SETTINGS="${GEN_TMP}/setting.ini"
  export QT_QPA_PLATFORM=offscreen
  export MPLBACKEND=Agg
  export OMP_NUM_THREADS=1
  export OPENBLAS_NUM_THREADS=1
  export MKL_NUM_THREADS=1
  export NUMEXPR_NUM_THREADS=1
  export PATH="${XDS_BIN_DIR}:${PATH}"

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
EOF

  PF_FLAG=()
  if [[ "${PATH_FILTER}" == "true" ]]; then
    PF_FLAG+=(--path-filter)
  fi

  if [[ "${USE_SINGULARITY}" == "true" ]]; then
    export SINGULARITY_CACHEDIR="${GEN_TMP}/singularity_cache"
    mkdir -p "${SINGULARITY_CACHEDIR}"
    module load "${MODULE_SINGULARITY}"
    singularity exec --bind "/scratch,/g/data,${GEN_TMP}" \
      --env "QT_QPA_PLATFORM=offscreen" \
      --env "MPLBACKEND=Agg" \
      --env "OMP_NUM_THREADS=1" \
      --env "OPENBLAS_NUM_THREADS=1" \
      --env "MKL_NUM_THREADS=1" \
      --env "NUMEXPR_NUM_THREADS=1" \
      --env "AUTOLEI_CONFIG_HOME=${AUTOLEI_CONFIG_HOME}" \
      --env "AUTOLEI_DATA_HOME=${AUTOLEI_DATA_HOME}" \
      --env "AUTOLEI_SETTINGS=${AUTOLEI_SETTINGS}" \
      --env "PREPEND_PATH=${XDS_BIN_DIR}" \
      "${SIF_IMAGE}" \
      autolei-process xds-generate "${PROJECT_DIR}" --settings "${SETTINGS_TXT}" ${PF_FLAG[@]+"${PF_FLAG[@]}"}
  else
    module unload python3 >/dev/null 2>&1 || true
    module load "${MODULE_PYTHON}"
    # shellcheck disable=SC1091
    source "${AUTOLEI_VENV}/bin/activate"
    autolei-process xds-generate "${PROJECT_DIR}" --settings "${SETTINGS_TXT}" ${PF_FLAG[@]+"${PF_FLAG[@]}"}
  fi
fi

echo "Scanning for XDS.INP datasets under: ${PROJECT_DIR}"

# Build tasks.txt safely (excluding backup/trash/trial dirs; POSIX-quoted; rejecting nested XDS.INP pairs)
DISCOVERED_DIRS=()
while IFS= read -r -d '' xds_inp; do
  ds_dir="$(dirname "${xds_inp}")"
  if [[ -f "${ds_dir}/.autolei-correct-comparison" ]]; then
    continue
  fi
  if [[ "${PATH_FILTER}" == "true" && "${ds_dir}" != "${PROJECT_DIR}" ]]; then
    rel="${ds_dir#"${PROJECT_DIR}"/}"
    if [[ "${rel}" == .* || "${rel}" == */.* || "${rel}" == *!* ]]; then
      continue
    fi
  fi
  DISCOVERED_DIRS+=("${ds_dir}")
done < <(
  find "${PROJECT_DIR}" \
    \( -name ".autolei-trash" -o -name ".autolei-backups" -o -name ".autolei_pbs_*" -o -name "merge_old*" \) -prune -o \
    -type f -name "XDS.INP" -print0 \
  | sort -z -V
)

# Guard against nested XDS.INP directories (which would cause WorkspaceBusy lock collisions across MPI workers)
: > "${TASKS_FILE}"
COUNT=0
for ds_dir in ${DISCOVERED_DIRS[@]+"${DISCOVERED_DIRS[@]}"}; do
  is_parent=false
  for other_dir in ${DISCOVERED_DIRS[@]+"${DISCOVERED_DIRS[@]}"}; do
    if [[ "${other_dir}" == "${ds_dir}/"* ]]; then
      is_parent=true
      echo "WARNING: Skipping parent directory with nested XDS.INP children to prevent lock collisions: ${ds_dir}" >&2
      break
    fi
  done
  if [[ "${is_parent}" == "true" ]]; then
    continue
  fi
  printf '%s %s %s\n' \
    "$(sh_quote "${WORKER_SCRIPT}")" \
    "$(sh_quote "${ds_dir}")" \
    "$(sh_quote "${SCRIPT_DIR}/config.env")" >> "${TASKS_FILE}"
  COUNT=$((COUNT + 1))
done

if [[ "${COUNT}" -eq 0 ]]; then
  echo "ERROR: No XDS.INP files found under ${PROJECT_DIR}." >&2
  echo "Tip: run './01_prepare_tasks.sh --generate' first if you have Input_parameters.txt." >&2
  exit 1
fi

echo "Generated ${TASKS_FILE} with ${COUNT} dataset tasks."
echo "Preview (first 5 tasks):"
head -n 5 "${TASKS_FILE}"
