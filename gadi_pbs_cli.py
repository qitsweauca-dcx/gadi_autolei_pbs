#!/usr/bin/env python3
"""
AutoLEI on NCI Gadi — PBS Pro Submission & Monitoring CLI
(Rocky Linux 8 / 9 / 10 & NCI Gadi Compatible)

Zero third-party dependencies (Python 3.9+ / latest 3.x standard library only). Works over
plain SSH on Rocky Linux 8/9/10 and NCI Gadi login nodes without X11 or VDI.

Features pure-ASCII topology, pipeline, wave-load, and queue graphs alongside
an interactive guided wizard (`autolei-gadi wizard`) and scriptable subcommands
(`submit`, `validate`, `graph`, `render`, `status`, `inspect`, `cancel`, `su`,
`logs`, `preset`).
"""

from __future__ import annotations

import argparse
import datetime
import getpass
import json
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
ALLINONE_TEMPLATE = SCRIPT_DIR / "autolei_gadi_allinone.pbs"
CONFIG_ENV_PATH = SCRIPT_DIR / "config.env"
SUBMIT_PIPELINE_SH = SCRIPT_DIR / "submit_pipeline.sh"
DEFAULT_PRESET_PATH = Path.home() / ".config" / "autolei_gadi_cli.json"

# Official NCI Gadi queue limits (https://opus.nci.org.au/ — Queue Limits):
# Max requestable PBS_MEM per node is 190GB (normal/express, 192GB phys) and 500GB (normalsr/expresssr, 512GiB phys).
QUEUE_SPECS: Dict[str, Dict[str, Any]] = {
    "normal": {
        "cores": 48,
        "mem_gb": 190,
        "phys_mem_gb": 192,
        "numa": 12,
        "max_jobfs_gb": 400,
        "max_nodes": 432,
        "su_rate": 2,
        "walltime_tiers": ((672, 48), (1440, 24), (2976, 10), (20736, 5)),
    },
    "express": {
        "cores": 48,
        "mem_gb": 190,
        "phys_mem_gb": 192,
        "numa": 12,
        "max_jobfs_gb": 400,
        "max_nodes": 66,
        "su_rate": 6,
        "walltime_tiers": ((480, 24), (3168, 5)),
    },
    "normalsr": {
        "cores": 104,
        "mem_gb": 500,
        "phys_mem_gb": 512,
        "numa": 13,
        "max_jobfs_gb": 400,
        "max_nodes": 100,
        "su_rate": 2,
        "walltime_tiers": ((1040, 48), (2080, 24), (4160, 10), (10400, 5)),
    },
    "expresssr": {
        "cores": 104,
        "mem_gb": 500,
        "phys_mem_gb": 512,
        "numa": 13,
        "max_jobfs_gb": 400,
        "max_nodes": 20,
        "su_rate": 6,
        "walltime_tiers": ((1040, 24), (2080, 5)),
    },
}

VALID_PROJECT_RE = re.compile(r"^[A-Za-z0-9_-]{2,24}$")
VALID_JOB_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9._-]{0,63}$")
VALID_WALLTIME_RE = re.compile(r"^\d{1,3}:[0-5]\d:[0-5]\d$")
VALID_JOBID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\[\]-]*$")

MODULAR_ACTION_MAP: Dict[str, str] = {
    "standard": "standard",
    "with-convert": "--with-convert",
    "--with-convert": "--with-convert",
    "apply-cell": "--apply-cell",
    "--apply-cell": "--apply-cell",
    "stage2-only": "--stage2-only",
    "--stage2-only": "--stage2-only",
}

BOOL_KEYS = {
    "use_iointensive",
    "use_fast_stage",
    "use_singularity",
    "run_convert",
    "run_xds_generate",
    "convert_generate_xds",
    "run_cell_corr",
    "run_parallel_stage",
    "use_cell_mode",
    "sync_xds_threads",
    "continue_on_failure",
    "path_filter",
    "refine_divergence",
    "refine_geometry",
    "refine_beam_centre",
    "run_refresh_excel",
    "run_phase_analyse",
    "phase_compare_correct",
    "auto_filter_picker",
    "run_cluster",
    "run_merge",
    "merge_accept_warnings",
    "run_shelx",
    "run_shelxt",
}

INT_KEYS = {
    "nodes": 2,
    "subnode_ncpus": 12,
    "subnode_mem_gb": 48,
    "ncores_per_task": 12,
    "xds_max_job": 1,
    "jobfs_gb": 100,
    "iointensive_units": 1,
    "task_timeout_sec": 1800,
}


def bash_dq_escape(value: str) -> str:
    """Escape characters unsafe inside a double-quoted bash assignment."""
    cleaned = value.replace("\r", " ").replace("\n", " ")
    return (
        cleaned.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("$", "\\$")
        .replace("`", "\\`")
    )


def bool_str(val: Any) -> str:
    return "true" if parse_bool_flag(val) else "false"


def parse_bool_flag(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    return str(val).strip().lower() in {"1", "true", "yes", "y", "on"}


def safe_int(val: Any, default: int) -> int:
    try:
        if isinstance(val, bool) or val is None:
            return default
        return int(str(val).strip())
    except (ValueError, TypeError):
        return default


def normalize_modular_action(action: str) -> str:
    key = str(action or "standard").strip().lower()
    return MODULAR_ACTION_MAP.get(key, key)


def sanitize_config(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Coerce loaded preset values to safe Python types so stringified JSON cannot misbehave."""
    for k in BOOL_KEYS:
        if k in cfg:
            cfg[k] = parse_bool_flag(cfg[k])
    for k, fallback in INT_KEYS.items():
        if k in cfg:
            cfg[k] = safe_int(cfg[k], fallback)
    if "modular_action" in cfg:
        cfg["modular_action"] = normalize_modular_action(str(cfg["modular_action"]))
    return cfg


def parse_config_env(path: Path) -> Dict[str, str]:
    """Read simple KEY=VALUE pairs from an existing config.env file."""
    data: Dict[str, str] = {}
    if not path.is_file():
        return data
    assign_re = re.compile(r"^\s*([A-Z0-9_]+)\s*=\s*(.*)$")
    for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        m = assign_re.match(line)
        if not m:
            continue
        key, val = m.group(1), m.group(2).strip()
        if val.startswith('"'):
            end_q = val.find('"', 1)
            if end_q != -1:
                val = val[1:end_q]
        elif val.startswith("'"):
            end_q = val.find("'", 1)
            if end_q != -1:
                val = val[1:end_q]
        else:
            val = val.split("#", 1)[0].strip()
        data[key] = val
    return data


def default_config() -> Dict[str, Any]:
    """Build baseline configuration seeded from local config.env and saved user preset."""
    user = getpass.getuser()
    env_data = parse_config_env(CONFIG_ENV_PATH)
    proj = env_data.get("PBS_PROJECT") or "ab12"
    queue = env_data.get("PBS_QUEUE") if env_data.get("PBS_QUEUE") in QUEUE_SPECS else "normal"

    cfg: Dict[str, Any] = {
        "mode": "allinone",
        "modular_action": "standard",
        "pbs_file": str(ALLINONE_TEMPLATE),
        "depend_jobid": "",
        "pbs_project": proj,
        "pbs_queue": queue,
        "job_name": "autolei_gadi",
        "sizing_mode": "nodes",
        "nodes": safe_int(env_data.get("NODES"), 2),
        "subnode_ncpus": 12,
        "subnode_mem_gb": 48,
        "ncores_per_task": safe_int(env_data.get("NCORES_PER_TASK"), 12),
        "xds_max_job": safe_int(env_data.get("XDS_MAX_JOB"), 1),
        "jobfs_gb": safe_int(re.sub(r"[^0-9]", "", env_data.get("JOBFS_XDS", "100")), 100),
        "walltime": env_data.get("WALLTIME_XDS", "02:00:00"),
        "pbs_storage": f"scratch/{proj}+gdata/{proj}",
        "use_iointensive": parse_bool_flag(env_data.get("USE_IOINTENSIVE", "false")),
        "iointensive_units": safe_int(env_data.get("IOINTENSIVE_UNITS"), 1),
        "use_fast_stage": parse_bool_flag(env_data.get("USE_FAST_STAGE", "false")),
        "project_dir": f"/scratch/{proj}/{user}/microed_project",
        "settings_txt": f"/scratch/{proj}/{user}/microed_project/Input_parameters.txt",
        "log_dir": f"/scratch/{proj}/{user}/microed_project/pbs_logs",
        "use_singularity": parse_bool_flag(env_data.get("USE_SINGULARITY", "false")),
        "autolei_venv": f"/g/data/{proj}/apps/venvs/autolei",
        "sif_image": f"/g/data/{proj}/apps/containers/autolei_gadi.sif",
        "xds_bin_dir": f"/g/data/{proj}/apps/xds",
        "run_convert": False,
        "convert_format": env_data.get("CONVERT_FORMAT", "mrc"),
        "run_xds_generate": False,
        "convert_generate_xds": parse_bool_flag(env_data.get("CONVERT_GENERATE_XDS", "true")),
        "run_cell_corr": False,
        "cell_sg_number": env_data.get("CELL_SG_NUMBER", ""),
        "cell_constants": env_data.get("CELL_CONSTANTS", ""),
        "run_parallel_stage": True,
        "parallel_mode": env_data.get("PARALLEL_MODE", "xds"),
        "use_cell_mode": parse_bool_flag(env_data.get("USE_CELL_MODE", "false")),
        "sync_xds_threads": parse_bool_flag(env_data.get("SYNC_XDS_THREADS", "true")),
        "continue_on_failure": parse_bool_flag(env_data.get("CONTINUE_ON_DATASET_FAILURE", "true")),
        "path_filter": parse_bool_flag(env_data.get("PATH_FILTER", "true")),
        "task_timeout_sec": safe_int(env_data.get("TASK_TIMEOUT_SEC"), 1800),
        "refine_divergence": parse_bool_flag(env_data.get("REFINE_DIVERGENCE", "true")),
        "refine_scale": env_data.get("REFINE_SCALE", "2.0"),
        "refine_geometry": parse_bool_flag(env_data.get("REFINE_GEOMETRY", "true")),
        "refine_beam_centre": parse_bool_flag(env_data.get("REFINE_BEAM_CENTRE", "false")),
        "refine_index": env_data.get("REFINE_INDEX", "false"),
        "refine_resolution": env_data.get("REFINE_RESOLUTION", "false"),
        "run_refresh_excel": True,
        "run_phase_analyse": parse_bool_flag(env_data.get("RUN_PHASE_ANALYSE", "true")),
        "phase_cutoff": env_data.get("PHASE_CUTOFF", "0.40"),
        "phase_compare_correct": parse_bool_flag(env_data.get("PHASE_COMPARE_CORRECT", "false")),
        "auto_filter_picker": parse_bool_flag(env_data.get("AUTO_FILTER_PICKER", "false")),
        "picker_min_isa": env_data.get("PICKER_MIN_ISA", "0"),
        "picker_min_cc12": env_data.get("PICKER_MIN_CC12", "0"),
        "picker_min_comp": env_data.get("PICKER_MIN_COMPLETENESS", "0"),
        "picker_sg": env_data.get("PICKER_SG", ""),
        "run_cluster": parse_bool_flag(env_data.get("RUN_CLUSTER", "false")),
        "cluster_distance": env_data.get("CLUSTER_DISTANCE", "0.25"),
        "run_merge": parse_bool_flag(env_data.get("RUN_MERGE", "false")),
        "merge_folder": env_data.get("MERGE_FOLDER", "merge"),
        "merge_accept_warnings": parse_bool_flag(env_data.get("MERGE_ACCEPT_WARNINGS", "false")),
        "run_shelx": parse_bool_flag(env_data.get("RUN_SHELX", "false")),
        "run_shelxt": parse_bool_flag(env_data.get("RUN_SHELXT", "false")),
    }

    if DEFAULT_PRESET_PATH.is_file():
        try:
            saved = json.loads(DEFAULT_PRESET_PATH.read_text(encoding="utf-8"))
            if isinstance(saved, dict):
                cfg.update(saved)
        except (OSError, ValueError):
            pass
    return sanitize_config(cfg)


def sync_paths_for_project(cfg: Dict[str, Any], proj: str) -> None:
    """Update derived Gadi /scratch and /g/data paths for a new project code."""
    user = getpass.getuser()
    cfg["pbs_project"] = proj
    cfg["pbs_storage"] = f"scratch/{proj}+gdata/{proj}"
    cfg["project_dir"] = f"/scratch/{proj}/{user}/microed_project"
    cfg["settings_txt"] = f"/scratch/{proj}/{user}/microed_project/Input_parameters.txt"
    cfg["log_dir"] = f"/scratch/{proj}/{user}/microed_project/pbs_logs"
    cfg["autolei_venv"] = f"/g/data/{proj}/apps/venvs/autolei"
    cfg["sif_image"] = f"/g/data/{proj}/apps/containers/autolei_gadi.sif"
    cfg["xds_bin_dir"] = f"/g/data/{proj}/apps/xds"


def compute_geometry(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Compute total CPUs, RAM, total jobfs, worker count, and OpenMPI --map-by policy."""
    queue = str(cfg["pbs_queue"]).strip()
    spec = QUEUE_SPECS.get(queue, QUEUE_SPECS["normal"])
    jobfs_per_node = safe_int(cfg.get("jobfs_gb"), 100)
    if cfg.get("sizing_mode") == "subnode":
        total_ncpus = safe_int(cfg.get("subnode_ncpus"), 12)
        total_mem_gb = safe_int(cfg.get("subnode_mem_gb"), 48)
        nodes_val = 1
        total_jobfs_gb = max(0, jobfs_per_node)
    else:
        nodes_val = safe_int(cfg.get("nodes"), 2)
        total_ncpus = max(0, nodes_val) * spec["cores"]
        total_mem_gb = max(0, nodes_val) * spec["mem_gb"]
        total_jobfs_gb = max(0, nodes_val) * max(0, jobfs_per_node)

    ncores = safe_int(cfg.get("ncores_per_task"), 12)
    workers = total_ncpus // ncores if (ncores >= 1 and total_ncpus >= 1) else 0
    numa = spec["numa"]
    head_cores = min(total_ncpus, spec["cores"]) if total_ncpus > 0 else spec["cores"]
    if ncores >= 1 and ncores <= numa and numa % ncores == 0:
        map_by = f"ppr:{numa // ncores}:NUMA:PE={ncores}"
    elif ncores >= 1:
        ppr = max(1, head_cores // ncores)
        map_by = f"ppr:{ppr}:node:PE={ncores}"
    else:
        map_by = "invalid"

    return {
        "spec": spec,
        "nodes": nodes_val,
        "total_ncpus": total_ncpus,
        "total_mem_gb": total_mem_gb,
        "total_jobfs_gb": total_jobfs_gb,
        "workers": workers,
        "map_by": map_by,
    }


def validate_config(cfg: Dict[str, Any]) -> Tuple[List[str], List[str], Dict[str, Any]]:
    """Validate PBS and AutoLEI workflow settings against NCI Gadi constraints."""
    errors: List[str] = []
    warnings: List[str] = []
    geom = compute_geometry(cfg)
    mode = str(cfg.get("mode", "allinone")).strip().lower()

    if mode not in {"allinone", "modular", "custom"}:
        errors.append(f"Unsupported mode '{mode}'. Choose one of: allinone, modular, custom.")
        return errors, warnings, geom

    dep = str(cfg.get("depend_jobid") or "").strip()
    if dep and not VALID_JOBID_RE.match(dep):
        errors.append("Dependency Job ID contains invalid characters (must start with alphanumeric).")

    if mode == "custom":
        if not Path(str(cfg["pbs_file"])).expanduser().is_file():
            errors.append(f"Custom PBS file not found: {cfg['pbs_file']}")
        if shutil.which("qsub") is None:
            warnings.append("'qsub' not found in PATH (expected off-cluster; required on NCI Gadi login nodes).")
        return errors, warnings, geom

    queue = str(cfg["pbs_queue"]).strip()
    if queue not in QUEUE_SPECS:
        errors.append(
            f"Unsupported Gadi compute queue '{queue}'. Choose one of: {', '.join(QUEUE_SPECS)}. "
            "(Note: on Gadi, 'iointensive' is a PBS resource enabled via --iointensive, not a queue.)"
        )
        return errors, warnings, geom

    spec = QUEUE_SPECS[queue]
    proj = str(cfg["pbs_project"]).strip()
    if not VALID_PROJECT_RE.match(proj):
        errors.append("NCI Project Code must be 2-24 alphanumeric/underscore/hyphen characters.")
    elif proj.lower() in {"ab12", "your_project_code"}:
        warnings.append(f"Project code '{proj}' looks like a placeholder; set --project <YOUR_PROJ> before Gadi submission.")

    job_name = str(cfg.get("job_name") or "").strip()
    if not VALID_JOB_NAME_RE.match(job_name):
        errors.append("Job name (-N) must start with a letter and contain only [A-Za-z0-9._-] (max 64 chars).")

    if mode == "modular" and cfg.get("sizing_mode") == "subnode":
        errors.append(
            "Modular mode (submit_pipeline.sh) always requests full nodes via NODES and does not support sub-node sizing. "
            "Use --nodes <N> for modular mode, or --mode allinone for sub-node test runs."
        )
    if mode == "modular" and dep:
        errors.append(
            "--depend is not supported in --mode modular (submit_pipeline.sh chains its own stage dependencies internally). "
            "Use --mode allinone or --mode custom for external afterok dependencies."
        )

    if cfg.get("sizing_mode") != "subnode":
        nodes_val = safe_int(cfg.get("nodes"), 0)
        if nodes_val < 1:
            errors.append(f"NODES ({nodes_val}) must be >= 1.")
        elif nodes_val > spec["max_nodes"]:
            errors.append(f"NODES ({nodes_val}) exceeds Gadi queue '{queue}' limit of {spec['max_nodes']} nodes.")
    else:
        sub_mem = safe_int(cfg.get("subnode_mem_gb"), 0)
        if not 1 <= sub_mem <= spec["mem_gb"]:
            errors.append(f"Sub-node RAM ({sub_mem} GB) must be between 1 and {spec['mem_gb']} GB for queue '{queue}'.")

    total_ncpus = geom["total_ncpus"]
    ncores = safe_int(cfg.get("ncores_per_task"), 0)
    xds_jobs = safe_int(cfg.get("xds_max_job"), 0)
    jobfs_gb = safe_int(cfg.get("jobfs_gb"), 0)
    timeout_sec = safe_int(cfg.get("task_timeout_sec"), 0)

    if total_ncpus < 1:
        errors.append("Total CPUs must be >= 1.")
    if ncores < 1:
        errors.append("NCORES_PER_TASK must be >= 1.")
    else:
        if total_ncpus >= 1 and total_ncpus % ncores != 0:
            errors.append(f"Total CPUs ({total_ncpus}) must be an exact multiple of NCORES_PER_TASK ({ncores}).")
        if total_ncpus > spec["cores"] and spec["cores"] % ncores != 0:
            errors.append(f"For multi-node jobs, NCORES_PER_TASK ({ncores}) must evenly divide {spec['cores']} cores/node.")
        if not 1 <= xds_jobs <= ncores:
            errors.append(f"XDS_MAX_JOB ({xds_jobs}) must be between 1 and NCORES_PER_TASK ({ncores}).")
    if cfg.get("sizing_mode") == "subnode" and total_ncpus > spec["cores"]:
        errors.append(f"Sub-node CPUs ({total_ncpus}) exceed 1 node ({spec['cores']} cores). Use --nodes instead.")
    if not 1 <= jobfs_gb <= spec["max_jobfs_gb"]:
        errors.append(f"Per-node jobfs ({jobfs_gb} GB) must be between 1 and {spec['max_jobfs_gb']} GB.")
    if timeout_sec < 1:
        errors.append(f"TASK_TIMEOUT_SEC ({timeout_sec}) must be >= 1.")

    wt = str(cfg["walltime"]).strip()
    if not VALID_WALLTIME_RE.match(wt):
        errors.append("Walltime must follow HHH:MM:SS with MM and SS in 00-59 (e.g., 02:00:00).")
    else:
        hh, mm, ss = (int(p) for p in wt.split(":"))
        total_sec = hh * 3600 + mm * 60 + ss
        if total_sec == 0:
            errors.append("Walltime must be greater than 00:00:00.")
        elif total_ncpus >= 1:
            max_hr = None
            for cpu_cap, hr_cap in spec["walltime_tiers"]:
                if total_ncpus <= cpu_cap:
                    max_hr = hr_cap
                    break
            if max_hr is not None and total_sec > max_hr * 3600:
                errors.append(
                    f"Walltime ({wt}) exceeds Gadi '{queue}' limit of {max_hr}:00:00 for {total_ncpus} CPUs."
                )

    if not str(cfg["pbs_storage"]).strip():
        errors.append("PBS storage cannot be empty (e.g., scratch/xy12+gdata/xy12).")
    if parse_bool_flag(cfg["use_iointensive"]) and safe_int(cfg.get("iointensive_units"), 0) < 1:
        errors.append("iointensive_units must be >= 1.")

    conv_fmt = str(cfg.get("convert_format", "mrc")).strip().lower()
    if conv_fmt not in {"mrc", "emd", "nxs"}:
        errors.append(f"Invalid convert_format '{conv_fmt}'. Expected mrc, emd, or nxs.")
    par_mode = str(cfg.get("parallel_mode", "xds")).strip().lower()
    if par_mode not in {"xds", "geometry", "refine"}:
        errors.append(f"Invalid parallel_mode '{par_mode}'. Expected xds, geometry, or refine.")
    mod_act = normalize_modular_action(str(cfg.get("modular_action", "standard")))
    if mode == "modular" and mod_act not in {"standard", "--with-convert", "--apply-cell", "--stage2-only"}:
        errors.append(f"Invalid modular action '{cfg.get('modular_action')}'. Expected standard, with-convert, apply-cell, or stage2-only.")

    reso_str = str(cfg.get("refine_resolution", "false")).strip()
    if reso_str.lower() not in {"", "false", "none"}:
        r_parts = reso_str.split()
        if len(r_parts) != 2:
            errors.append("REFINE_RESOLUTION must be two space-separated bounds 'low high' (e.g., '20 0.8') or 'false'.")
        else:
            try:
                [float(x) for x in r_parts]
            except ValueError:
                errors.append("REFINE_RESOLUTION bounds must be numeric (e.g., '20 0.8').")

    if not str(cfg["project_dir"]).strip():
        errors.append("project_dir cannot be empty.")

    needs_cell = parse_bool_flag(cfg.get("run_cell_corr")) or (mode == "modular" and mod_act == "--apply-cell")
    runs_parallel = (mode == "modular" and mod_act != "--stage2-only") or (
        mode == "allinone" and parse_bool_flag(cfg.get("run_parallel_stage"))
    )
    if needs_cell and runs_parallel and par_mode != "xds":
        errors.append(
            f"Cannot combine CellCorr with PARALLEL_MODE='{par_mode}' in the same job: "
            "ed_refine_geo.py reads stale Round-1 P1 XPARM.XDS and overwrites CellCorr UNIT_CELL_CONSTANTS back to P1. "
            "Run Round 2 with --parallel-mode xds --cell-mode first, then Round 3 with --parallel-mode refine (without CellCorr)."
        )
    if needs_cell and runs_parallel and par_mode == "xds" and not parse_bool_flag(cfg.get("use_cell_mode")):
        warnings.append(
            "CellCorr is enabled with --no-cell-mode; Round 2 normally passes --cell-mode so xdsrunner2.xlsx is generated."
        )
    if needs_cell:
        try:
            sg = int(str(cfg["cell_sg_number"]).strip())
            if not 1 <= sg <= 230:
                errors.append("CellCorr Space Group Number must be between 1 and 230.")
        except ValueError:
            errors.append("CellCorr Space Group Number must be an integer (1-230).")
        parts = str(cfg["cell_constants"]).replace(",", " ").split()
        if len(parts) != 6:
            errors.append("CellCorr Unit Cell Constants must contain 6 space-separated numbers.")
        else:
            try:
                [float(x) for x in parts]
            except ValueError:
                errors.append("CellCorr Unit Cell Constants must all be numeric.")

    if parse_bool_flag(cfg.get("run_cluster")) and str(cfg.get("merge_folder", "merge")).strip() != "merge":
        warnings.append("AutoLEI 'cluster' reads '${PROJECT_DIR}/merge/XSCALE.LP'; consider setting --merge-folder merge.")

    if shutil.which("qsub") is None:
        warnings.append("'qsub' not found in PATH (expected off-cluster; required on NCI Gadi login nodes).")

    return errors, warnings, geom


def render_allinone_script(template_text: str, cfg: Dict[str, Any]) -> str:
    """Patch #PBS headers and USER CONFIGURATION block of autolei_gadi_allinone.pbs."""
    geom = compute_geometry(cfg)
    proj = str(cfg["pbs_project"]).strip()
    queue = str(cfg["pbs_queue"]).strip()
    job_name = str(cfg["job_name"]).strip() or "autolei_gadi"
    use_io = bool(cfg["use_iointensive"])
    io_units = int(cfg["iointensive_units"])

    header_updates = {
        "#PBS -P": f"#PBS -P {proj}",
        "#PBS -q": f"#PBS -q {queue}",
        "#PBS -N": f"#PBS -N {job_name}",
        "#PBS -l ncpus=": f"#PBS -l ncpus={geom['total_ncpus']}",
        "#PBS -l mem=": f"#PBS -l mem={geom['total_mem_gb']}GB",
        "#PBS -l jobfs=": f"#PBS -l jobfs={geom['total_jobfs_gb']}GB",
        "#PBS -l walltime=": f"#PBS -l walltime={str(cfg['walltime']).strip()}",
        "#PBS -l storage=": f"#PBS -l storage={str(cfg['pbs_storage']).strip()}",
    }

    var_updates: Dict[str, str] = {
        "PROJECT_DIR": f'"{bash_dq_escape(str(cfg["project_dir"]).rstrip("/"))}"',
        "SETTINGS_TXT": f'"{bash_dq_escape(str(cfg["settings_txt"]))}"',
        "LOG_DIR": f'"{bash_dq_escape(str(cfg["log_dir"]).rstrip("/"))}"',
        "USE_SINGULARITY": bool_str(bool(cfg["use_singularity"])),
        "AUTOLEI_VENV": f'"{bash_dq_escape(str(cfg["autolei_venv"]))}"',
        "SIF_IMAGE": f'"{bash_dq_escape(str(cfg["sif_image"]))}"',
        "XDS_BIN_DIR": f'"{bash_dq_escape(str(cfg["xds_bin_dir"]))}"',
        "NCORES_PER_TASK": str(int(cfg["ncores_per_task"])),
        "XDS_MAX_JOB": str(int(cfg["xds_max_job"])),
        "SYNC_XDS_THREADS": bool_str(bool(cfg["sync_xds_threads"])),
        "TASK_TIMEOUT_SEC": str(int(cfg["task_timeout_sec"])),
        "CONTINUE_ON_DATASET_FAILURE": bool_str(bool(cfg["continue_on_failure"])),
        "PATH_FILTER": bool_str(bool(cfg["path_filter"])),
        "USE_FAST_STAGE": bool_str(bool(cfg["use_fast_stage"])),
        "USE_IOINTENSIVE": bool_str(use_io),
        "RUN_CONVERT": bool_str(bool(cfg["run_convert"])),
        "CONVERT_FORMAT": f'"{bash_dq_escape(str(cfg["convert_format"]))}"',
        "RUN_XDS_GENERATE": bool_str(bool(cfg["run_xds_generate"])),
        "RUN_CELL_CORR": bool_str(bool(cfg["run_cell_corr"])),
        "CELL_SG_NUMBER": f'"{bash_dq_escape(str(cfg["cell_sg_number"]))}"',
        "CELL_CONSTANTS": f'"{bash_dq_escape(str(cfg["cell_constants"]))}"',
        "RUN_PARALLEL_STAGE": bool_str(bool(cfg["run_parallel_stage"])),
        "PARALLEL_MODE": f'"{bash_dq_escape(str(cfg["parallel_mode"]))}"',
        "USE_CELL_MODE": bool_str(bool(cfg["use_cell_mode"])),
        "REFINE_DIVERGENCE": bool_str(bool(cfg["refine_divergence"])),
        "REFINE_SCALE": f'"{bash_dq_escape(str(cfg["refine_scale"]))}"',
        "REFINE_GEOMETRY": bool_str(bool(cfg["refine_geometry"])),
        "REFINE_BEAM_CENTRE": bool_str(bool(cfg["refine_beam_centre"])),
        "REFINE_INDEX": f'"{bash_dq_escape(str(cfg["refine_index"]))}"',
        "REFINE_RESOLUTION": f'"{bash_dq_escape(str(cfg["refine_resolution"]))}"',
        "RUN_REFRESH_EXCEL": bool_str(bool(cfg["run_refresh_excel"])),
        "RUN_PHASE_ANALYSE": bool_str(bool(cfg["run_phase_analyse"])),
        "PHASE_CUTOFF": f'"{bash_dq_escape(str(cfg["phase_cutoff"]))}"',
        "PHASE_COMPARE_CORRECT": bool_str(bool(cfg["phase_compare_correct"])),
        "AUTO_FILTER_PICKER": bool_str(bool(cfg["auto_filter_picker"])),
        "PICKER_MIN_ISA": f'"{bash_dq_escape(str(cfg["picker_min_isa"]))}"',
        "PICKER_MIN_CC12": f'"{bash_dq_escape(str(cfg["picker_min_cc12"]))}"',
        "PICKER_MIN_COMPLETENESS": f'"{bash_dq_escape(str(cfg["picker_min_comp"]))}"',
        "PICKER_SG": f'"{bash_dq_escape(str(cfg["picker_sg"]))}"',
        "RUN_CLUSTER": bool_str(bool(cfg["run_cluster"])),
        "CLUSTER_DISTANCE": f'"{bash_dq_escape(str(cfg["cluster_distance"]))}"',
        "RUN_MERGE": bool_str(bool(cfg["run_merge"])),
        "MERGE_FOLDER": f'"{bash_dq_escape(str(cfg["merge_folder"]))}"',
        "MERGE_ACCEPT_WARNINGS": bool_str(bool(cfg["merge_accept_warnings"])),
        "RUN_SHELX": bool_str(bool(cfg["run_shelx"])),
        "RUN_SHELXT": bool_str(bool(cfg["run_shelxt"])),
    }

    in_user_config = False
    out_lines: List[str] = []
    assign_re = re.compile(r"^([A-Z0-9_]+)=")

    for line in template_text.splitlines():
        if line.startswith("# USER CONFIGURATION"):
            in_user_config = True
        elif line.startswith("# RUNTIME SETUP & VALIDATION"):
            in_user_config = False

        if line.startswith("##PBS -l iointensive=") or line.startswith("#PBS -l iointensive="):
            out_lines.append(f"#PBS -l iointensive={io_units}" if use_io else f"##PBS -l iointensive={io_units}")
            continue

        matched_header = False
        for prefix, replacement in header_updates.items():
            if line.startswith(prefix):
                out_lines.append(replacement)
                matched_header = True
                break
        if matched_header:
            continue

        if in_user_config:
            m = assign_re.match(line)
            if m and m.group(1) in var_updates:
                out_lines.append(f"{m.group(1)}={var_updates[m.group(1)]}")
                continue

        out_lines.append(line)

    return "\n".join(out_lines) + "\n"


def render_config_env(cfg: Dict[str, Any]) -> str:
    """Render a clean config.env for the modular multi-stage Gadi kit."""
    proj = bash_dq_escape(str(cfg["pbs_project"]).strip())
    queue = bash_dq_escape(str(cfg["pbs_queue"]).strip())
    storage = bash_dq_escape(str(cfg["pbs_storage"]).strip())
    return (
        "# Auto-generated by AutoLEI Gadi PBS CLI\n"
        f'PBS_PROJECT="{proj}"\n'
        f'PBS_QUEUE="{queue}"\n'
        f'PBS_STORAGE="{storage}"\n\n'
        f'USE_IOINTENSIVE={bool_str(bool(cfg["use_iointensive"]))}\n'
        f'IOINTENSIVE_UNITS={int(cfg["iointensive_units"])}\n'
        f'CONVERT_USE_IOINTENSIVE={bool_str(bool(cfg["use_iointensive"]))}\n\n'
        f'CONVERT_QUEUE="{queue}"\n'
        "CONVERT_NCPUS=24\n"
        'CONVERT_MEM="96GB"\n'
        'CONVERT_JOBFS="100GB"\n'
        'WALLTIME_CONVERT="02:00:00"\n'
        f'CONVERT_FORMAT="{bash_dq_escape(str(cfg["convert_format"]))}"\n'
        f'CONVERT_GENERATE_XDS={bool_str(cfg["convert_generate_xds"])}\n\n'
        f'NODES={int(cfg["nodes"])}\n'
        f'NCORES_PER_TASK={int(cfg["ncores_per_task"])}\n'
        f'XDS_MAX_JOB={int(cfg["xds_max_job"])}\n'
        f'SYNC_XDS_THREADS={bool_str(bool(cfg["sync_xds_threads"]))}\n'
        f'TASK_TIMEOUT_SEC={int(cfg["task_timeout_sec"])}\n'
        f'WALLTIME_XDS="{bash_dq_escape(str(cfg["walltime"]))}"\n'
        f'JOBFS_XDS="{int(cfg["jobfs_gb"])}GB"\n'
        f'CONTINUE_ON_DATASET_FAILURE={bool_str(bool(cfg["continue_on_failure"]))}\n'
        f'PARALLEL_MODE="{bash_dq_escape(str(cfg["parallel_mode"]))}"\n\n'
        f'CELL_SG_NUMBER="{bash_dq_escape(str(cfg["cell_sg_number"]))}"\n'
        f'CELL_CONSTANTS="{bash_dq_escape(str(cfg["cell_constants"]))}"\n\n'
        f'REFINE_DIVERGENCE={bool_str(bool(cfg["refine_divergence"]))}\n'
        f'REFINE_SCALE="{bash_dq_escape(str(cfg["refine_scale"]))}"\n'
        f'REFINE_GEOMETRY={bool_str(bool(cfg["refine_geometry"]))}\n'
        f'REFINE_BEAM_CENTRE={bool_str(bool(cfg["refine_beam_centre"]))}\n'
        f'REFINE_INDEX="{bash_dq_escape(str(cfg["refine_index"]))}"\n'
        f'REFINE_RESOLUTION="{bash_dq_escape(str(cfg["refine_resolution"]))}"\n\n'
        "POST_NCPUS=8\n"
        'POST_MEM="32GB"\n'
        'POST_JOBFS="20GB"\n'
        'WALLTIME_POST="01:00:00"\n\n'
        f'PROJECT_DIR="{bash_dq_escape(str(cfg["project_dir"]).rstrip("/"))}"\n'
        f'SETTINGS_TXT="{bash_dq_escape(str(cfg["settings_txt"]))}"\n'
        'TASKS_FILE="${PROJECT_DIR}/tasks.txt"\n'
        f'LOG_DIR="{bash_dq_escape(str(cfg["log_dir"]).rstrip("/"))}"\n\n'
        'MODULE_OPENMPI=""\n'
        'MODULE_NCI_PARALLEL="nci-parallel/1.0.0a"\n'
        'MODULE_PYTHON="python3/3.12.1"\n'
        'MODULE_SINGULARITY="singularity"\n\n'
        f'USE_SINGULARITY={bool_str(bool(cfg["use_singularity"]))}\n'
        f'SIF_IMAGE="{bash_dq_escape(str(cfg["sif_image"]))}"\n'
        f'AUTOLEI_VENV="{bash_dq_escape(str(cfg["autolei_venv"]))}"\n'
        f'XDS_BIN_DIR="{bash_dq_escape(str(cfg["xds_bin_dir"]))}"\n\n'
        f'USE_CELL_MODE={bool_str(bool(cfg["use_cell_mode"]))}\n'
        f'PATH_FILTER={bool_str(bool(cfg["path_filter"]))}\n'
        f'USE_FAST_STAGE={bool_str(bool(cfg["use_fast_stage"]))}\n'
        f'RUN_PHASE_ANALYSE={bool_str(bool(cfg["run_phase_analyse"]))}\n'
        f'PHASE_CUTOFF="{bash_dq_escape(str(cfg["phase_cutoff"]))}"\n'
        f'PHASE_COMPARE_CORRECT={bool_str(bool(cfg["phase_compare_correct"]))}\n\n'
        f'AUTO_FILTER_PICKER={bool_str(bool(cfg["auto_filter_picker"]))}\n'
        f'PICKER_MIN_ISA="{bash_dq_escape(str(cfg["picker_min_isa"]))}"\n'
        f'PICKER_MIN_CC12="{bash_dq_escape(str(cfg["picker_min_cc12"]))}"\n'
        f'PICKER_MIN_COMPLETENESS="{bash_dq_escape(str(cfg["picker_min_comp"]))}"\n'
        f'PICKER_SG="{bash_dq_escape(str(cfg["picker_sg"]))}"\n\n'
        f'RUN_MERGE={bool_str(cfg["run_merge"])}\n'
        f'MERGE_FOLDER="{bash_dq_escape(str(cfg["merge_folder"]))}"\n'
        f'MERGE_ACCEPT_WARNINGS={bool_str(cfg["merge_accept_warnings"])}\n'
        f'RUN_CLUSTER={bool_str(cfg["run_cluster"])}\n'
        f'CLUSTER_DISTANCE="{bash_dq_escape(str(cfg["cluster_distance"]))}"\n'
        f'RUN_SHELX={bool_str(cfg["run_shelx"])}\n'
        f'RUN_SHELXT={bool_str(cfg["run_shelxt"])}\n'
    )


def save_preset(cfg: Dict[str, Any], path: Path = DEFAULT_PRESET_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")


def render_pipeline_ascii(cfg: Dict[str, Any]) -> str:
    """Render a pure-ASCII end-to-end AutoLEI pipeline diagram."""
    def box(title: str, detail: str, active: bool) -> List[str]:
        mark = "ON " if active else "off"
        w = max(len(title) + 7, len(detail) + 2, 22)
        top = "+" + ("=" if active else "-") * w + "+"
        l1 = f"| [{mark}] {title}".ljust(w + 1) + "|"
        l2 = f"| {detail}".ljust(w + 1) + "|"
        return [top, l1, l2, top]

    is_mod = cfg.get("mode") == "modular"
    mod_act = normalize_modular_action(str(cfg.get("modular_action", "standard")))

    if is_mod:
        s0_on = mod_act == "--with-convert"
        s0_parts = []
        if s0_on:
            s0_parts.append(f"convert:{cfg['convert_format']}")
            if parse_bool_flag(cfg.get("convert_generate_xds", True)):
                s0_parts.append("xds-gen")
        cc_on = mod_act == "--apply-cell"
        s1_on = mod_act != "--stage2-only"
    else:
        s0_on = parse_bool_flag(cfg["run_convert"]) or parse_bool_flag(cfg["run_xds_generate"])
        s0_parts = []
        if parse_bool_flag(cfg["run_convert"]):
            s0_parts.append(f"convert:{cfg['convert_format']}")
        if parse_bool_flag(cfg["run_xds_generate"]):
            s0_parts.append("xds-gen")
        cc_on = parse_bool_flag(cfg["run_cell_corr"])
        s1_on = parse_bool_flag(cfg["run_parallel_stage"])

    s0_det = ", ".join(s0_parts) if s0_parts else "skipped"
    cc_det = f"SG={cfg['cell_sg_number']}" if cc_on else "skipped"
    s1_det = f"{cfg['parallel_mode']}" + (" --cell" if parse_bool_flag(cfg["use_cell_mode"]) else "") if s1_on else "skipped"

    s2_parts = []
    if is_mod or parse_bool_flag(cfg["run_refresh_excel"]):
        s2_parts.append("xlsx")
    if parse_bool_flag(cfg["run_phase_analyse"]):
        s2_parts.append("phase")
    if parse_bool_flag(cfg["auto_filter_picker"]):
        s2_parts.append("picker")
    if parse_bool_flag(cfg["run_merge"]):
        s2_parts.append("merge")
    if parse_bool_flag(cfg["run_cluster"]):
        s2_parts.append("cluster")
    if parse_bool_flag(cfg["run_shelx"]):
        s2_parts.append("shelx" + ("+T" if parse_bool_flag(cfg["run_shelxt"]) else ""))
    elif parse_bool_flag(cfg["run_shelxt"]):
        s2_parts.append("shelxt")
    s2_on = bool(s2_parts)
    s2_det = ",".join(s2_parts) if s2_parts else "skipped"

    boxes = [
        box("Stage 0", s0_det, s0_on),
        box("CellCorr", cc_det, cc_on),
        box("Stage 1 MPI", s1_det, s1_on),
        box("Stage 2", s2_det, s2_on),
    ]
    lines: List[str] = ["Pipeline Flow ([ON ] = active in this job, [off] = skipped):"]
    for row_idx in range(4):
        sep = " --> " if row_idx == 1 else "     "
        lines.append("  " + sep.join(b[row_idx] for b in boxes))
    return "\n".join(lines)


def render_topology_ascii(cfg: Dict[str, Any], geom: Dict[str, Any], datasets: Optional[int] = None) -> str:
    """Render a pure-ASCII Gadi node / NUMA / worker core topology & wave graph."""
    spec = geom["spec"]
    queue = str(cfg["pbs_queue"])
    nodes = max(0, int(geom["nodes"]))
    total_ncpus = max(0, int(geom["total_ncpus"]))
    total_mem = max(0, int(geom["total_mem_gb"]))
    ncores = max(1, safe_int(cfg.get("ncores_per_task"), 12))
    xds_jobs = max(1, safe_int(cfg.get("xds_max_job"), 1))
    workers = max(0, int(geom["workers"]))
    cores_per_node = spec["cores"]
    cores_per_numa = spec["numa"]
    num_numas = cores_per_node // cores_per_numa

    width = 80
    raw_hdr = f"+-- Gadi Compute Topology: {nodes} x {queue} ({total_ncpus} CPUs, {total_mem} GB RAM) "
    if len(raw_hdr) >= width - 1:
        header = raw_hdr[: width - 4] + "...+"
    else:
        header = raw_hdr.ljust(width - 1, "-") + "+"
    footer = "+" + "-" * (width - 2) + "+"
    out: List[str] = [header]

    def row(text: str) -> str:
        if len(text) > width - 4:
            text = text[: width - 7] + "..."
        return "| " + text.ljust(width - 4) + " |"

    out.append(row(f"OpenMPI map: --map-by {geom['map_by']}  |  XDS: {xds_jobs} job x {max(1, ncores // xds_jobs)} thr"))

    if workers == 0 or nodes == 0:
        out.append(row("(Invalid worker geometry; fix errors below to preview node layout.)"))
    else:
        shown_nodes = min(nodes, 4)
        workers_per_node = workers // nodes if cfg.get("sizing_mode") != "subnode" else workers
        w_idx = 0
        for n in range(shown_nodes):
            node_cpus = total_ncpus if cfg.get("sizing_mode") == "subnode" else cores_per_node
            node_mem = total_mem if cfg.get("sizing_mode") == "subnode" else spec["mem_gb"]
            out.append(row(f"Node {n} [{node_cpus}c / {node_mem}GB max PBS mem]:"))

            if ncores <= cores_per_numa and cores_per_numa % ncores == 0:
                w_per_numa = cores_per_numa // ncores
                numa_cells: List[str] = []
                used_w = 0
                for numa_i in range(num_numas):
                    if used_w >= workers_per_node:
                        numa_cells.append(f"N{numa_i}[{'.' * cores_per_numa}]")
                        continue
                    take = min(w_per_numa, workers_per_node - used_w)
                    bar_fill = "#" * (take * ncores) + "." * (cores_per_numa - take * ncores)
                    label = f"W{w_idx}" if take == 1 else f"W{w_idx}-W{w_idx + take - 1}"
                    numa_cells.append(f"N{numa_i}[{bar_fill}]{label}")
                    w_idx += take
                    used_w += take
                for i in range(0, len(numa_cells), 2):
                    out.append(row("  " + "  |  ".join(numa_cells[i : i + 2])))
            else:
                w_cells = []
                for _ in range(workers_per_node):
                    w_cells.append(f"W{w_idx}[{'#' * min(ncores, 16)}:{ncores}c]")
                    w_idx += 1
                for i in range(0, len(w_cells), 3):
                    out.append(row("  " + "  ".join(w_cells[i : i + 3])))

        if nodes > shown_nodes:
            out.append(row(f"... ({nodes - shown_nodes} more identical node(s), W{w_idx}..W{workers - 1})"))

    fast_tier = (
        f"/iointensive (-l iointensive={cfg['iointensive_units']})"
        if parse_bool_flag(cfg["use_iointensive"])
        else f"$PBS_JOBFS ({geom['total_jobfs_gb']}GB total, {cfg['jobfs_gb']}GB/node)"
    )
    stage_mode = "staged" if parse_bool_flag(cfg["use_fast_stage"]) else "direct /scratch"
    out.append(row(f"Storage: {cfg['pbs_storage']} | {stage_mode}"))
    out.append(row(f"Fast Scratch: {fast_tier}"))

    if datasets is not None and datasets > 0 and workers > 0:
        waves = (datasets + workers - 1) // workers
        out.append(row("-" * (width - 4)))
        out.append(row(f"Estimated Workload Schedule ({datasets} datasets / {workers} workers -> {waves} wave(s)):"))
        max_waves_show = min(waves, 6)
        rem = datasets
        for wv in range(1, max_waves_show + 1):
            active = min(workers, rem)
            idle = workers - active
            bar_len = 32
            act_ch = round(bar_len * active / workers)
            bar = "#" * act_ch + "." * (bar_len - act_ch)
            out.append(row(f"  Wave {wv}: [{bar}] {active:>3}/{workers} active" + (f" ({idle} idle)" if idle else "")))
            rem -= active
        if waves > max_waves_show:
            out.append(row(f"  ... ({waves - max_waves_show} more wave(s))"))

    out.append(footer)
    return "\n".join(out)


def render_qstat_ascii(rows: Sequence[Tuple[str, str, str, str, str, str]]) -> str:
    """Render an ASCII horizontal bar chart summarizing PBS job states."""
    counts: Dict[str, int] = {}
    for r in rows:
        st = r[4]
        counts[st] = counts.get(st, 0) + 1
    labels = {"R": "Running", "Q": "Queued ", "H": "Held   ", "E": "Exiting", "S": "Suspend"}
    total = len(rows)
    if total == 0:
        return ""
    lines = [f"Queue State Graph (Total: {total} job(s)):"]
    for st in sorted(counts.keys()):
        cnt = counts[st]
        bar_len = max(1, round(30 * cnt / total))
        lbl = labels.get(st, f"State {st}")
        lines.append(f"  {st} ({lbl}) | {'#' * bar_len:<30} | {cnt}")
    return "\n".join(lines)


def print_summary(
    cfg: Dict[str, Any],
    geom: Dict[str, Any],
    errors: List[str],
    warnings: List[str],
    *,
    show_graph: bool = True,
    datasets: Optional[int] = None,
) -> None:
    print("==================================================================")
    print("AutoLEI NCI Gadi PBS Configuration Summary")
    print("==================================================================")
    if cfg.get("mode") == "custom":
        print("  Submission Mode : custom (existing PBS script)")
        print(f"  PBS Script      : {cfg['pbs_file']}")
        if cfg.get("depend_jobid"):
            print(f"  Dependency      : -W depend=afterok:{cfg['depend_jobid']}")
        print("==================================================================")
    else:
        io_str = f"iointensive={cfg['iointensive_units']}" if parse_bool_flag(cfg["use_iointensive"]) else "off"
        mod_act = normalize_modular_action(str(cfg.get("modular_action", "standard")))
        print(f"  Submission Mode : {cfg['mode']}" + (f" ({mod_act})" if cfg["mode"] == "modular" else ""))
        print(f"  Project / Queue : -P {cfg['pbs_project']}  -q {cfg['pbs_queue']}  -N {cfg['job_name']}")
        print(
            f"  Resources       : ncpus={geom['total_ncpus']}, mem={geom['total_mem_gb']}GB, "
            f"jobfs={geom['total_jobfs_gb']}GB ({cfg['jobfs_gb']}GB/node), walltime={cfg['walltime']}"
        )
        print(f"  Storage / IO    : {cfg['pbs_storage']} | {io_str} | fast_stage={cfg['use_fast_stage']}")
        print(f"  Parallel Layout : {geom['workers']} worker(s) x {cfg['ncores_per_task']} cores (--map-by {geom['map_by']})")
        print(f"  Project Dir     : {cfg['project_dir']}")
        print(f"  Environment     : {'Singularity (' + str(cfg['sif_image']) + ')' if cfg['use_singularity'] else 'Python venv (' + str(cfg['autolei_venv']) + ')'}")
        if cfg.get("depend_jobid"):
            print(f"  Dependency      : -W depend=afterok:{cfg['depend_jobid']}")
        print("==================================================================")
        if show_graph:
            print("")
            print(render_pipeline_ascii(cfg))
            print("")
            print(render_topology_ascii(cfg, geom, datasets=datasets))
            print("")
    for w in warnings:
        print(f"  [WARNING] {w}")
    for e in errors:
        print(f"  [ERROR]   {e}", file=sys.stderr)


def run_command(cmd: Sequence[str], cwd: Optional[Path] = None, timeout: int = 120) -> subprocess.CompletedProcess:
    return subprocess.run(
        list(cmd),
        cwd=str(cwd) if cwd else None,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def prompt_str(label: str, default: str) -> str:
    ans = input(f"  {label} [{default}]: ").strip()
    return ans if ans else default


def prompt_bool(label: str, default: bool) -> bool:
    hint = "Y/n" if default else "y/N"
    while True:
        ans = input(f"  {label} [{hint}]: ").strip().lower()
        if not ans:
            return default
        if ans in {"y", "yes", "1", "true"}:
            return True
        if ans in {"n", "no", "0", "false"}:
            return False
        print("    Please enter 'y' or 'n'.")


def prompt_int(label: str, default: int, min_val: int = 1) -> int:
    while True:
        raw = input(f"  {label} [{default}]: ").strip()
        if not raw:
            return default
        try:
            v = int(raw)
            if v >= min_val:
                return v
        except ValueError:
            pass
        print(f"    Please enter an integer >= {min_val}.")


def apply_cli_overrides(cfg: Dict[str, Any], args: argparse.Namespace) -> Dict[str, Any]:
    """Merge optional preset file and explicit CLI flags into cfg."""
    if getattr(args, "preset", None):
        preset_path = Path(args.preset).expanduser()
        if not preset_path.is_file():
            raise SystemExit(f"ERROR: Preset file not found: {preset_path}")
        try:
            loaded = json.loads(preset_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise SystemExit(f"ERROR: Failed to parse preset JSON '{preset_path}': {exc}") from exc
        if not isinstance(loaded, dict):
            raise SystemExit(f"ERROR: Preset JSON must be an object/dict: {preset_path}")
        cfg.update(loaded)
        sanitize_config(cfg)

    if getattr(args, "nodes", None) is not None and getattr(args, "subnode_cpus", None) is not None:
        raise SystemExit("ERROR: Cannot combine --nodes with --subnode-cpus; choose one sizing mode.")

    # Project code triggers path sync unless explicit paths are also given
    if getattr(args, "project", None):
        if not getattr(args, "no_sync_paths", False):
            sync_paths_for_project(cfg, args.project)
        else:
            cfg["pbs_project"] = args.project

    direct_map = {
        "mode": "mode",
        "action": "modular_action",
        "pbs_file": "pbs_file",
        "depend": "depend_jobid",
        "queue": "pbs_queue",
        "job_name": "job_name",
        "nodes": "nodes",
        "cores_per_task": "ncores_per_task",
        "xds_max_job": "xds_max_job",
        "jobfs": "jobfs_gb",
        "walltime": "walltime",
        "storage": "pbs_storage",
        "iointensive_units": "iointensive_units",
        "project_dir": "project_dir",
        "settings_txt": "settings_txt",
        "log_dir": "log_dir",
        "venv": "autolei_venv",
        "sif": "sif_image",
        "xds_bin_dir": "xds_bin_dir",
        "convert_format": "convert_format",
        "sg": "cell_sg_number",
        "cell": "cell_constants",
        "parallel_mode": "parallel_mode",
        "task_timeout": "task_timeout_sec",
        "phase_cutoff": "phase_cutoff",
        "picker_min_isa": "picker_min_isa",
        "picker_min_cc12": "picker_min_cc12",
        "picker_min_comp": "picker_min_comp",
        "picker_sg": "picker_sg",
        "cluster_distance": "cluster_distance",
        "merge_folder": "merge_folder",
    }
    for arg_name, cfg_key in direct_map.items():
        val = getattr(args, arg_name, None)
        if val is not None:
            cfg[cfg_key] = val

    if getattr(args, "action", None) is not None:
        cfg["modular_action"] = normalize_modular_action(args.action)

    if getattr(args, "nodes", None) is not None:
        cfg["sizing_mode"] = "nodes"
    if getattr(args, "subnode_cpus", None) is not None:
        cfg["sizing_mode"] = "subnode"
        cfg["subnode_ncpus"] = args.subnode_cpus
    if getattr(args, "subnode_mem", None) is not None:
        cfg["subnode_mem_gb"] = args.subnode_mem

    if getattr(args, "project_dir", None):
        pdir = str(args.project_dir).rstrip("/")
        if getattr(args, "settings_txt", None) is None:
            cfg["settings_txt"] = f"{pdir}/Input_parameters.txt"
        if getattr(args, "log_dir", None) is None:
            cfg["log_dir"] = f"{pdir}/pbs_logs"

    bool_flags = {
        "iointensive": "use_iointensive",
        "fast_stage": "use_fast_stage",
        "singularity": "use_singularity",
        "convert": "run_convert",
        "xds_generate": "run_xds_generate",
        "cell_corr": "run_cell_corr",
        "parallel": "run_parallel_stage",
        "cell_mode": "use_cell_mode",
        "refresh_excel": "run_refresh_excel",
        "phase_analyse": "run_phase_analyse",
        "path_filter": "path_filter",
        "compare_correct": "phase_compare_correct",
        "auto_picker": "auto_filter_picker",
        "cluster": "run_cluster",
        "merge": "run_merge",
        "accept_warnings": "merge_accept_warnings",
        "shelx": "run_shelx",
        "shelxt": "run_shelxt",
    }
    for arg_name, cfg_key in bool_flags.items():
        val = getattr(args, arg_name, None)
        if val is not None:
            cfg[cfg_key] = bool(val)

    if getattr(args, "xds_generate", None) is not None:
        cfg["convert_generate_xds"] = bool(args.xds_generate)

    return sanitize_config(cfg)


def execute_submit(
    cfg: Dict[str, Any],
    *,
    dry_run: bool = False,
    assume_yes: bool = False,
    save_script: Optional[str] = None,
    show_graph: bool = True,
    datasets: Optional[int] = None,
) -> int:
    errors, warnings, geom = validate_config(cfg)
    print_summary(cfg, geom, errors, warnings, show_graph=show_graph, datasets=datasets)
    if errors:
        return 2

    mode = str(cfg["mode"])
    dep = str(cfg.get("depend_jobid") or "").strip()

    if mode == "modular":
        if not SUBMIT_PIPELINE_SH.is_file():
            print(f"ERROR: Modular launcher not found: {SUBMIT_PIPELINE_SH}", file=sys.stderr)
            return 1
        env_text = render_config_env(cfg)
        mod_act = normalize_modular_action(str(cfg["modular_action"]))
        cmd = ["bash", str(SUBMIT_PIPELINE_SH)]
        if mod_act != "standard":
            cmd.append(mod_act)
        if dry_run:
            print(f"[DRY-RUN] Would write {CONFIG_ENV_PATH} and run: {shlex.join(cmd)}")
            return 0
        if not assume_yes and not prompt_bool(f"Write config.env and run `{shlex.join(cmd)}`?", True):
            print("Submission cancelled.")
            return 0
        try:
            save_preset(cfg)
        except OSError:
            pass
        CONFIG_ENV_PATH.write_bytes(env_text.encode("utf-8"))
        proc = run_command(cmd, cwd=SCRIPT_DIR)
    else:
        if mode == "allinone":
            if not ALLINONE_TEMPLATE.is_file():
                print(f"ERROR: Template not found: {ALLINONE_TEMPLATE}", file=sys.stderr)
                return 1
            script_text = render_allinone_script(ALLINONE_TEMPLATE.read_text(encoding="utf-8"), cfg)
            if save_script:
                target_pbs = Path(save_script).expanduser().resolve()
            else:
                stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
                out_dir = Path(str(cfg["log_dir"])) if Path(str(cfg["project_dir"])).is_dir() else SCRIPT_DIR
                target_pbs = out_dir / f"submitted_{cfg['job_name']}_{stamp}.pbs"
        else:
            script_text = ""
            target_pbs = Path(str(cfg["pbs_file"])).expanduser().resolve()

        cmd = ["qsub"]
        if dep:
            cmd.extend(["-W", f"depend=afterok:{dep}"])
        cmd.append(str(target_pbs))

        if dry_run:
            print(f"[DRY-RUN] Command: {shlex.join(cmd)}")
            return 0
        if shutil.which("qsub") is None:
            print(
                "ERROR: 'qsub' not found in PATH. Run on an NCI Gadi login node, or use `render --output job.pbs`.",
                file=sys.stderr,
            )
            return 1
        if not assume_yes and not prompt_bool(f"Submit job with `{shlex.join(cmd)}`?", True):
            print("Submission cancelled.")
            return 0
        if mode == "allinone":
            target_pbs.parent.mkdir(parents=True, exist_ok=True)
            target_pbs.write_bytes(script_text.encode("utf-8"))
            print(f"Wrote PBS script (LF): {target_pbs}")
        try:
            save_preset(cfg)
        except OSError:
            pass
        proc = run_command(cmd, cwd=target_pbs.parent)

    if proc.stdout.strip():
        print(proc.stdout.strip())
    if proc.stderr.strip():
        print(proc.stderr.strip(), file=sys.stderr)
    return proc.returncode


# ------------------------------------------------------------------------------
# SUBCOMMAND HANDLERS
# ------------------------------------------------------------------------------
def cmd_wizard(_args: argparse.Namespace) -> int:
    cfg = default_config()
    print("\n=== AutoLEI on NCI Gadi — Interactive PBS Submission Wizard ===\n")

    print("[1/4] Submission Mode & NCI Project")
    mode = prompt_str("Mode (allinone / modular / custom)", str(cfg["mode"])).lower()
    if mode not in {"allinone", "modular", "custom"}:
        print(f"ERROR: Invalid mode '{mode}'.", file=sys.stderr)
        return 2
    cfg["mode"] = mode

    if mode == "custom":
        cfg["pbs_file"] = prompt_str("Path to existing .pbs file", str(cfg["pbs_file"]))
        cfg["depend_jobid"] = prompt_str("Optional afterok Job ID (blank = none)", "")
        dry = prompt_bool("Dry-run only (do not submit yet)?", False)
        return execute_submit(cfg, dry_run=dry)

    if mode == "modular":
        raw_act = prompt_str(
            "Modular action (standard / with-convert / apply-cell / stage2-only)",
            str(cfg["modular_action"]).lstrip("-") or "standard",
        )
        cfg["modular_action"] = normalize_modular_action(raw_act)

    old_proj = str(cfg["pbs_project"])
    new_proj = prompt_str("NCI Project Code (-P)", old_proj)
    if new_proj != old_proj:
        sync_paths_for_project(cfg, new_proj)
    cfg["pbs_queue"] = prompt_str("Compute Queue (normal / normalsr / express / expresssr)", str(cfg["pbs_queue"]))
    cfg["job_name"] = prompt_str("PBS Job Name (-N)", str(cfg["job_name"]))

    print("\n[2/4] Compute Resources & Storage")
    if mode == "allinone" and prompt_bool("Use sub-node sizing for a small single-node test?", cfg["sizing_mode"] == "subnode"):
        cfg["sizing_mode"] = "subnode"
        cfg["subnode_ncpus"] = prompt_int("CPUs (e.g., 12 or 24)", int(cfg["subnode_ncpus"]))
        cfg["subnode_mem_gb"] = prompt_int("RAM in GB (e.g., 48 or 96)", int(cfg["subnode_mem_gb"]))
    else:
        cfg["sizing_mode"] = "nodes"
        cfg["nodes"] = prompt_int("Number of full nodes", max(1, int(cfg["nodes"])))

    q_spec = QUEUE_SPECS.get(str(cfg["pbs_queue"]), QUEUE_SPECS["normal"])
    default_cores = q_spec["numa"]
    cur_cores = int(cfg["ncores_per_task"])
    suggested_cores = cur_cores if (cur_cores >= 1 and q_spec["cores"] % cur_cores == 0) else default_cores
    cfg["ncores_per_task"] = prompt_int(
        f"Cores per dataset (NUMA-aligned default={default_cores})", suggested_cores
    )
    cfg["walltime"] = prompt_str("Walltime (HH:MM:SS)", str(cfg["walltime"]))
    cfg["jobfs_gb"] = prompt_int("Per-node $PBS_JOBFS in GB (max 400)", int(cfg["jobfs_gb"]))
    cfg["pbs_storage"] = prompt_str("PBS Storage (-l storage=)", str(cfg["pbs_storage"]))
    cfg["use_fast_stage"] = prompt_bool("Stage dataset files to local NVMe before XDS?", bool(cfg["use_fast_stage"]))
    cfg["use_iointensive"] = prompt_bool("Request Gadi -l iointensive=N (/iointensive NVMe tier)?", bool(cfg["use_iointensive"]))
    if cfg["use_iointensive"]:
        cfg["iointensive_units"] = prompt_int("iointensive units", int(cfg["iointensive_units"]))

    print("\n[3/4] Project Paths & Software Environment")
    cfg["project_dir"] = prompt_str("Project Directory (/scratch/...)", str(cfg["project_dir"])).rstrip("/")
    cfg["settings_txt"] = prompt_str("Input_parameters.txt path", f"{cfg['project_dir']}/Input_parameters.txt")
    cfg["log_dir"] = prompt_str("PBS Log Directory", f"{cfg['project_dir']}/pbs_logs").rstrip("/")
    cfg["xds_bin_dir"] = prompt_str("XDS Binaries Directory", str(cfg["xds_bin_dir"]))
    cfg["use_singularity"] = prompt_bool("Use Singularity container (.sif) instead of Python venv?", bool(cfg["use_singularity"]))
    if cfg["use_singularity"]:
        cfg["sif_image"] = prompt_str("Singularity .sif path", str(cfg["sif_image"]))
    else:
        cfg["autolei_venv"] = prompt_str("Python venv path", str(cfg["autolei_venv"]))

    print("\n[4/4] AutoLEI Workflow Stages")
    mod_act = normalize_modular_action(str(cfg["modular_action"]))
    if mode == "modular":
        if mod_act == "--with-convert":
            cfg["convert_format"] = prompt_str("Raw format (mrc / emd / nxs)", str(cfg["convert_format"])).lower()
            cfg["convert_generate_xds"] = prompt_bool("Generate XDS.INP after conversion?", bool(cfg["convert_generate_xds"]))
        if mod_act == "--apply-cell":
            cfg["cell_sg_number"] = prompt_str("Space Group Number (1-230)", str(cfg["cell_sg_number"]))
            cfg["cell_constants"] = prompt_str("Unit Cell (a b c alpha beta gamma)", str(cfg["cell_constants"]))
            cfg["parallel_mode"] = "xds"
            cfg["use_cell_mode"] = True
            print("    -> Round 2 CellCorr requires PARALLEL_MODE='xds' and USE_CELL_MODE=true (set automatically; run 'refine' in Round 3).")
        elif mod_act != "--stage2-only":
            cfg["parallel_mode"] = prompt_str("Parallel mode (xds / geometry / refine)", str(cfg["parallel_mode"])).lower()
            cfg["use_cell_mode"] = prompt_bool("Use cell-corrected mode (--cell)?", bool(cfg["use_cell_mode"]))
    else:
        cfg["run_convert"] = prompt_bool("Run Stage 0 Raw Convert (MRC/EMD/NXS -> SMV)?", bool(cfg["run_convert"]))
        if cfg["run_convert"]:
            cfg["convert_format"] = prompt_str("Raw format (mrc / emd / nxs)", str(cfg["convert_format"])).lower()
        cfg["run_xds_generate"] = prompt_bool("Generate XDS.INP from Input_parameters.txt?", bool(cfg["run_xds_generate"]))
        cfg["run_cell_corr"] = prompt_bool("Run CellCorr (apply SG & unit cell to all XDS.INP — Round 2)?", bool(cfg["run_cell_corr"]))
        if cfg["run_cell_corr"]:
            cfg["cell_sg_number"] = prompt_str("Space Group Number (1-230)", str(cfg["cell_sg_number"]))
            cfg["cell_constants"] = prompt_str("Unit Cell (a b c alpha beta gamma)", str(cfg["cell_constants"]))
        cfg["run_parallel_stage"] = prompt_bool("Run Multi-Node Parallel Stage?", bool(cfg["run_parallel_stage"]))
        if cfg["run_parallel_stage"]:
            if cfg["run_cell_corr"]:
                cfg["parallel_mode"] = "xds"
                cfg["use_cell_mode"] = True
                print("    -> Round 2 CellCorr requires PARALLEL_MODE='xds' and USE_CELL_MODE=true (set automatically; run 'refine' in Round 3).")
            else:
                cfg["parallel_mode"] = prompt_str("Parallel mode (xds / geometry / refine)", str(cfg["parallel_mode"])).lower()
                cfg["use_cell_mode"] = prompt_bool("Use cell-corrected mode (--cell)?", bool(cfg["use_cell_mode"]))

    cfg["run_phase_analyse"] = prompt_bool("Run phase-analyse (cell grouping & symmetry)?", bool(cfg["run_phase_analyse"]))
    cfg["auto_filter_picker"] = prompt_bool("Auto-filter workbook into xdspicker.xlsx?", bool(cfg["auto_filter_picker"]))
    if cfg["auto_filter_picker"]:
        cfg["picker_min_isa"] = prompt_str("Min ISa (0 disables)", str(cfg["picker_min_isa"]))
        cfg["picker_min_cc12"] = prompt_str("Min CC1/2 % (0 disables)", str(cfg["picker_min_cc12"]))
        cfg["picker_sg"] = prompt_str("Filter SG number (blank = any)", str(cfg["picker_sg"]))
    cfg["run_merge"] = prompt_bool("Run XSCALE merge?", bool(cfg["run_merge"]))
    if cfg["run_merge"]:
        cfg["merge_accept_warnings"] = prompt_bool("Pass --accept-warnings to merge?", bool(cfg["merge_accept_warnings"]))
    cfg["run_cluster"] = prompt_bool("Run intensity clustering (requires merge output)?", bool(cfg["run_cluster"]))
    cfg["run_shelx"] = prompt_bool("Run SHELX export (XDSCONV)?", bool(cfg["run_shelx"]))
    cfg["run_shelxt"] = prompt_bool("Run SHELXT structure solution?", bool(cfg["run_shelxt"]))
    if mode != "modular":
        cfg["depend_jobid"] = prompt_str("Optional afterok dependency Job ID (blank = none)", "")
    else:
        cfg["depend_jobid"] = ""
    est_ds = prompt_int("Estimated dataset count for ASCII wave graph (0 = skip)", 0, min_val=0)
    ds_opt = est_ds if est_ds > 0 else None

    errors, warnings, geom = validate_config(cfg)
    print("")
    print_summary(cfg, geom, errors, warnings, show_graph=True, datasets=ds_opt)
    if errors:
        print("Fix the validation errors above before submitting.", file=sys.stderr)
        return 2

    while True:
        action = prompt_str("Action: (s)ubmit via qsub, (d)ry-run, (w)rite script only, (q)uit", "d").lower()
        if action in {"q", "quit"}:
            save_preset(cfg)
            print(f"Saved preset to {DEFAULT_PRESET_PATH}. Bye.")
            return 0
        if action in {"w", "write"}:
            default_out = str(CONFIG_ENV_PATH) if cfg["mode"] == "modular" else str(SCRIPT_DIR / "autolei_gadi_custom.pbs")
            out = prompt_str("Output path", default_out)
            dest = Path(out).expanduser().resolve()
            dest.parent.mkdir(parents=True, exist_ok=True)
            text = (
                render_config_env(cfg)
                if cfg["mode"] == "modular"
                else render_allinone_script(ALLINONE_TEMPLATE.read_text(encoding="utf-8"), cfg)
            )
            dest.write_bytes(text.encode("utf-8"))
            save_preset(cfg)
            print(f"Wrote LF file to {dest} and saved preset.")
            return 0
        if action in {"d", "dry", "dry-run"}:
            return execute_submit(cfg, dry_run=True, assume_yes=False, show_graph=False, datasets=ds_opt)
        if action in {"s", "submit"}:
            return execute_submit(cfg, dry_run=False, assume_yes=False, show_graph=False, datasets=ds_opt)
        print("    Please enter s, d, w, or q.")


def cmd_validate(args: argparse.Namespace) -> int:
    cfg = apply_cli_overrides(default_config(), args)
    errors, warnings, geom = validate_config(cfg)
    print_summary(cfg, geom, errors, warnings, show_graph=not args.no_graph, datasets=args.datasets)
    if errors:
        return 2
    print("Validation PASSED.")
    return 0


def cmd_graph(args: argparse.Namespace) -> int:
    cfg = apply_cli_overrides(default_config(), args)
    errors, warnings, geom = validate_config(cfg)
    print(render_pipeline_ascii(cfg))
    print("")
    print(render_topology_ascii(cfg, geom, datasets=args.datasets))
    for w in warnings:
        print(f"[WARNING] {w}", file=sys.stderr)
    for e in errors:
        print(f"[ERROR]   {e}", file=sys.stderr)
    return 2 if errors else 0


def cmd_render(args: argparse.Namespace) -> int:
    cfg = apply_cli_overrides(default_config(), args)
    errors, warnings, _ = validate_config(cfg)
    for w in warnings:
        print(f"[WARNING] {w}", file=sys.stderr)
    if errors and not args.force:
        for e in errors:
            print(f"[ERROR] {e}", file=sys.stderr)
        return 2

    if cfg["mode"] == "modular":
        text = render_config_env(cfg)
    elif cfg["mode"] == "custom":
        src = Path(str(cfg["pbs_file"])).expanduser()
        if not src.is_file():
            print(f"ERROR: Custom PBS file not found: {src}", file=sys.stderr)
            return 1
        text = src.read_text(encoding="utf-8").replace("\r\n", "\n")
    else:
        if not ALLINONE_TEMPLATE.is_file():
            print(f"ERROR: Template not found: {ALLINONE_TEMPLATE}", file=sys.stderr)
            return 1
        text = render_allinone_script(ALLINONE_TEMPLATE.read_text(encoding="utf-8"), cfg)

    if args.output:
        dest = Path(args.output).expanduser().resolve()
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(text.encode("utf-8"))
        print(f"Wrote LF file: {dest}")
    else:
        sys.stdout.write(text)
    return 0


def cmd_submit(args: argparse.Namespace) -> int:
    cfg = apply_cli_overrides(default_config(), args)
    if args.save_preset:
        save_preset(cfg, Path(args.save_preset).expanduser())
    return execute_submit(
        cfg,
        dry_run=bool(args.dry_run),
        assume_yes=bool(args.yes),
        save_script=args.save_script,
        show_graph=not args.no_graph,
        datasets=args.datasets,
    )


def cmd_status(args: argparse.Namespace) -> int:
    if shutil.which("qstat") is None:
        print("ERROR: 'qstat' not found in PATH (must be run on NCI Gadi).", file=sys.stderr)
        return 1
    user = args.user or getpass.getuser()
    proc = run_command(["qstat", "-w", "-u", user])
    if proc.returncode != 0:
        proc = run_command(["qstat", "-u", user])
    if proc.returncode != 0:
        print(proc.stderr.strip() or f"qstat failed (rc={proc.returncode})", file=sys.stderr)
        return proc.returncode
    if args.raw or not proc.stdout.strip():
        print(proc.stdout.strip() or f"No active PBS jobs for user '{user}'.")
        return 0

    rows: List[Tuple[str, str, str, str, str, str]] = []
    for line in proc.stdout.splitlines():
        parts = line.split()
        if not parts or not (".gadi-pbs" in parts[0] or parts[0][0].isdigit()):
            continue
        if len(parts) >= 11:
            # PBS Pro qstat -w -u: JobID[0] User[1] Queue[2] Name[3] SessID[4] NDS[5] TSK[6] ReqMem[7] ReqTime[8] S[9] ElapTime[10]
            rows.append((parts[0], parts[3], parts[1], f"{parts[8]} ({parts[10]})", parts[9], parts[2]))
        elif len(parts) >= 6:
            rows.append((parts[0], parts[1], parts[2], parts[3], parts[4], parts[5]))

    if not rows:
        print(proc.stdout.strip())
        return 0
    if not args.no_graph:
        print(render_qstat_ascii(rows))
        print("")
    fmt = "{:<22} {:<20} {:<12} {:<20} {:<5} {:<14}"
    print(fmt.format("JOB ID", "NAME", "USER", "WALLTIME (ELAPSED)", "STATE", "QUEUE"))
    print("-" * 98)
    for r in rows:
        print(fmt.format(*r))
    return 0


def cmd_inspect(args: argparse.Namespace) -> int:
    if shutil.which("qstat") is None:
        print("ERROR: 'qstat' not found in PATH.", file=sys.stderr)
        return 1
    if not VALID_JOBID_RE.match(args.job_id):
        print(f"ERROR: Invalid Job ID: {args.job_id}", file=sys.stderr)
        return 2
    proc = run_command(["qstat", "-xf", args.job_id])
    if proc.stdout:
        print(proc.stdout.rstrip())
    if proc.stderr:
        print(proc.stderr.rstrip(), file=sys.stderr)
    return proc.returncode


def cmd_cancel(args: argparse.Namespace) -> int:
    if shutil.which("qdel") is None:
        print("ERROR: 'qdel' not found in PATH.", file=sys.stderr)
        return 1
    if not VALID_JOBID_RE.match(args.job_id):
        print(f"ERROR: Invalid Job ID: {args.job_id}", file=sys.stderr)
        return 2
    if not args.yes and not prompt_bool(f"Cancel PBS job '{args.job_id}' via qdel?", False):
        print("Aborted.")
        return 0
    proc = run_command(["qdel", args.job_id])
    if proc.stdout:
        print(proc.stdout.rstrip())
    if proc.stderr:
        print(proc.stderr.rstrip(), file=sys.stderr)
    return proc.returncode


def cmd_su(args: argparse.Namespace) -> int:
    if shutil.which("nci_account") is None:
        print("ERROR: 'nci_account' not found in PATH (NCI Gadi utility).", file=sys.stderr)
        return 1
    if args.project:
        if not VALID_PROJECT_RE.match(args.project):
            print(f"ERROR: Invalid NCI project code: {args.project}", file=sys.stderr)
            return 2
        cmd = ["nci_account", "-P", args.project]
    else:
        proj = str(default_config().get("pbs_project", "")).strip()
        cmd = (
            ["nci_account", "-P", proj]
            if VALID_PROJECT_RE.match(proj) and proj.lower() not in {"ab12", "your_project_code"}
            else ["nci_account"]
        )
    proc = run_command(cmd)
    if proc.stdout:
        print(proc.stdout.rstrip())
    if proc.stderr:
        print(proc.stderr.rstrip(), file=sys.stderr)
    return proc.returncode


def cmd_logs(args: argparse.Namespace) -> int:
    if args.file:
        target = Path(args.file).expanduser()
        if not target.is_file():
            print(f"ERROR: Log file not found: {target}", file=sys.stderr)
            return 1
        lines = target.read_text(encoding="utf-8", errors="replace").splitlines()
        n = max(1, int(args.lines))
        print(f"=== Last {min(n, len(lines))} lines of {target} ===")
        print("\n".join(lines[-n:]))
        return 0

    log_dir = Path(args.dir or str(default_config()["log_dir"])).expanduser()
    if not log_dir.is_dir():
        print(f"ERROR: Log directory not found: {log_dir}", file=sys.stderr)
        return 1
    files = sorted(
        (p for p in log_dir.iterdir() if p.is_file()),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if not files:
        print(f"No log files found in {log_dir}.")
        return 0
    if args.latest:
        target = files[0]
        lines = target.read_text(encoding="utf-8", errors="replace").splitlines()
        n = max(1, int(args.lines))
        print(f"=== Last {min(n, len(lines))} lines of {target} ===")
        print("\n".join(lines[-n:]))
        return 0
    print(f"Recent files in {log_dir}:")
    for p in files[:20]:
        mtime = datetime.datetime.fromtimestamp(p.stat().st_mtime).strftime("%Y-%m-%d %H:%M:%S")
        print(f"  {mtime}  {p.stat().st_size:>10} B  {p.name}")
    return 0


def cmd_preset(args: argparse.Namespace) -> int:
    if args.preset_action == "show":
        print(json.dumps(default_config(), indent=2))
        return 0
    if args.preset_action == "save":
        dest = Path(args.path).expanduser() if args.path else DEFAULT_PRESET_PATH
        save_preset(default_config(), dest)
        print(f"Saved preset to {dest}")
        return 0
    if args.preset_action == "load":
        if not args.path:
            print("ERROR: Provide a preset JSON path to load.", file=sys.stderr)
            return 2
        src = Path(args.path).expanduser()
        if not src.is_file():
            print(f"ERROR: Preset file not found: {src}", file=sys.stderr)
            return 1
        try:
            data = json.loads(src.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            print(f"ERROR: Failed to parse preset JSON '{src}': {exc}", file=sys.stderr)
            return 1
        if not isinstance(data, dict):
            print(f"ERROR: Preset JSON must be an object/dict: {src}", file=sys.stderr)
            return 2
        merged = default_config()
        merged.update(data)
        save_preset(sanitize_config(merged), DEFAULT_PRESET_PATH)
        print(f"Loaded {src} -> {DEFAULT_PRESET_PATH}")
        return 0
    return 1


# ------------------------------------------------------------------------------
# ARGUMENT PARSER
# ------------------------------------------------------------------------------
def add_common_job_flags(p: argparse.ArgumentParser) -> None:
    p.add_argument("--preset", help="Load base settings from a JSON preset file")
    p.add_argument("--mode", choices=("allinone", "modular", "custom"), help="Submission mode")
    p.add_argument(
        "--action",
        choices=("standard", "with-convert", "apply-cell", "stage2-only", "--with-convert", "--apply-cell", "--stage2-only"),
        help="Modular submit_pipeline.sh action (e.g., standard, with-convert, apply-cell, stage2-only)",
    )
    p.add_argument("--pbs-file", help="Path to an existing .pbs script (for --mode custom)")
    p.add_argument("--depend", help="PBS afterok dependency Job ID (e.g., 12345678.gadi-pbs)")

    p.add_argument("-P", "--project", help="NCI Gadi project code (also syncs default paths unless --no-sync-paths)")
    p.add_argument("--no-sync-paths", action="store_true", help="Do not rewrite /scratch and /g/data paths when -P changes")
    p.add_argument("-q", "--queue", choices=tuple(QUEUE_SPECS.keys()), help="Gadi compute queue")
    p.add_argument("-N", "--job-name", help="PBS job name")
    p.add_argument("--nodes", type=int, help="Number of full compute nodes")
    p.add_argument("--subnode-cpus", type=int, help="Single-node test CPU count (allinone mode)")
    p.add_argument("--subnode-mem", type=int, help="Single-node test RAM in GB (allinone mode)")
    p.add_argument("--cores-per-task", type=int, help="CPU cores pinned per dataset (NCORES_PER_TASK)")
    p.add_argument("--xds-max-job", type=int, help="XDS MAXIMUM_NUMBER_OF_JOBS (default 1)")
    p.add_argument("--jobfs", type=int, help="Per-node $PBS_JOBFS in GB (max 400)")
    p.add_argument("--walltime", help="Walltime HH:MM:SS (e.g., 02:00:00)")
    p.add_argument("--storage", help="PBS -l storage= value (e.g., scratch/xy12+gdata/xy12)")
    p.add_argument("--iointensive", action=argparse.BooleanOptionalAction, default=None, help="Enable/disable -l iointensive=N")
    p.add_argument("--iointensive-units", type=int, help="Units for -l iointensive=N")
    p.add_argument("--fast-stage", action=argparse.BooleanOptionalAction, default=None, help="Stage datasets to NVMe before XDS")

    p.add_argument("--project-dir", help="Experiment project root on /scratch")
    p.add_argument("--settings-txt", help="Path to Input_parameters.txt")
    p.add_argument("--log-dir", help="PBS log output directory")
    p.add_argument("--singularity", action=argparse.BooleanOptionalAction, default=None, help="Use Singularity .sif instead of venv")
    p.add_argument("--venv", help="Path to AutoLEI Python venv")
    p.add_argument("--sif", help="Path to AutoLEI Singularity .sif image")
    p.add_argument("--xds-bin-dir", help="Directory containing xds_par, xscale_par, xdsconv")

    p.add_argument("--convert", action=argparse.BooleanOptionalAction, default=None, help="Run Stage 0 raw image conversion")
    p.add_argument("--convert-format", choices=("mrc", "emd", "nxs"), help="Raw image format for Stage 0")
    p.add_argument("--xds-generate", action=argparse.BooleanOptionalAction, default=None, help="Run xds-generate")
    p.add_argument("--cell-corr", action=argparse.BooleanOptionalAction, default=None, help="Run CellCorr before Stage 1")
    p.add_argument("--sg", help="Target Space Group Number (1-230) for CellCorr")
    p.add_argument("--cell", help="Target unit cell 'a b c alpha beta gamma' for CellCorr")
    p.add_argument("--parallel-mode", choices=("xds", "geometry", "refine"), help="Stage 1 parallel execution mode")
    p.add_argument("--cell-mode", action=argparse.BooleanOptionalAction, default=None, help="Use --cell mode (xdsrunner2.xlsx)")
    p.add_argument("--task-timeout", type=int, help="Per-dataset timeout in seconds")
    p.add_argument("--parallel", action=argparse.BooleanOptionalAction, default=None, help="Enable/disable Stage 1 parallel run")
    p.add_argument("--refresh-excel", action=argparse.BooleanOptionalAction, default=None, help="Enable/disable xdsrunner*.xlsx refresh")
    p.add_argument("--phase-analyse", action=argparse.BooleanOptionalAction, default=None, help="Enable/disable phase-analyse")
    p.add_argument("--path-filter", action=argparse.BooleanOptionalAction, default=None, help="Enable/disable '.' / '!' directory filter")
    p.add_argument("--phase-cutoff", help="Cell clustering cutoff (default 0.40)")
    p.add_argument("--compare-correct", action=argparse.BooleanOptionalAction, default=None, help="Enable --compare-correct trials")
    p.add_argument("--auto-picker", action=argparse.BooleanOptionalAction, default=None, help="Auto-filter xdspicker.xlsx")
    p.add_argument("--picker-min-isa", help="Minimum ISa for auto-picker")
    p.add_argument("--picker-min-cc12", help="Minimum CC1/2 %% for auto-picker")
    p.add_argument("--picker-min-comp", help="Minimum completeness %% for auto-picker")
    p.add_argument("--picker-sg", help="Filter exact space group number in auto-picker")
    p.add_argument("--cluster", action=argparse.BooleanOptionalAction, default=None, help="Run intensity clustering")
    p.add_argument("--cluster-distance", help="Clustering distance cutoff (default 0.25)")
    p.add_argument("--merge", action=argparse.BooleanOptionalAction, default=None, help="Run XSCALE merge")
    p.add_argument("--merge-folder", help="Merge output subdirectory name")
    p.add_argument("--accept-warnings", action=argparse.BooleanOptionalAction, default=None, help="Pass --accept-warnings to merge")
    p.add_argument("--shelx", action=argparse.BooleanOptionalAction, default=None, help="Run SHELX export")
    p.add_argument("--shelxt", action=argparse.BooleanOptionalAction, default=None, help="Run SHELXT structure solution")
    p.add_argument("--datasets", type=int, default=None, help="Estimated dataset count for ASCII wave-schedule graph")
    p.add_argument("--no-graph", action="store_true", help="Suppress ASCII topology/pipeline diagrams")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="autolei-gadi",
        description="Rocky Linux compatible CLI for configuring, submitting (qsub), and monitoring AutoLEI PBS jobs on NCI Gadi.",
    )
    sub = parser.add_subparsers(dest="command")

    p_wiz = sub.add_parser("wizard", help="Interactive guided prompt to configure and submit a PBS job")
    p_wiz.set_defaults(func=cmd_wizard)

    p_val = sub.add_parser("validate", help="Validate PBS resource sizing and render ASCII topology graph")
    add_common_job_flags(p_val)
    p_val.set_defaults(func=cmd_validate)

    p_grp = sub.add_parser("graph", help="Display ASCII pipeline flow, node/NUMA topology, and wave-schedule graph")
    add_common_job_flags(p_grp)
    p_grp.set_defaults(func=cmd_graph)

    p_ren = sub.add_parser("render", help="Render the standalone .pbs script (or config.env) without submitting")
    add_common_job_flags(p_ren)
    p_ren.add_argument("-o", "--output", help="Write rendered script to file instead of stdout")
    p_ren.add_argument("--force", action="store_true", help="Render even if validation reports errors")
    p_ren.set_defaults(func=cmd_render)

    p_sub = sub.add_parser("submit", help="Generate script/config and submit via qsub")
    add_common_job_flags(p_sub)
    p_sub.add_argument("--dry-run", action="store_true", help="Print exact command without running qsub")
    p_sub.add_argument("-y", "--yes", action="store_true", help="Skip interactive confirmation prompt")
    p_sub.add_argument("--save-script", help="Save generated all-in-one .pbs script to a specific path")
    p_sub.add_argument("--save-preset", help="Also save effective settings to a JSON preset file")
    p_sub.set_defaults(func=cmd_submit)

    p_stat = sub.add_parser("status", help="List active PBS jobs (qstat -u) with ASCII state graph")
    p_stat.add_argument("--user", help="Username to query (default: current user)")
    p_stat.add_argument("--raw", action="store_true", help="Print raw qstat output")
    p_stat.add_argument("--no-graph", action="store_true", help="Suppress ASCII queue state graph")
    p_stat.set_defaults(func=cmd_status)

    p_ins = sub.add_parser("inspect", help="Inspect full PBS job details (qstat -xf <JOBID>)")
    p_ins.add_argument("job_id", help="PBS Job ID")
    p_ins.set_defaults(func=cmd_inspect)

    p_can = sub.add_parser("cancel", help="Cancel a PBS job (qdel <JOBID>)")
    p_can.add_argument("job_id", help="PBS Job ID")
    p_can.add_argument("-y", "--yes", action="store_true", help="Skip confirmation prompt")
    p_can.set_defaults(func=cmd_cancel)

    p_su = sub.add_parser("su", help="Check NCI Gadi Service Unit balance (nci_account)")
    p_su.add_argument("-P", "--project", help="NCI project code")
    p_su.set_defaults(func=cmd_su)

    p_log = sub.add_parser("logs", help="List or tail PBS log files")
    p_log.add_argument("--dir", help="PBS log directory (default: configured LOG_DIR)")
    p_log.add_argument("--file", help="Specific log file to tail")
    p_log.add_argument("--latest", action="store_true", help="Tail the most recently modified file in --dir")
    p_log.add_argument("-n", "--lines", type=int, default=80, help="Number of tail lines (default: 80)")
    p_log.set_defaults(func=cmd_logs)

    p_pre = sub.add_parser("preset", help="Inspect, save, or load JSON presets")
    p_pre.add_argument("preset_action", choices=("show", "save", "load"))
    p_pre.add_argument("path", nargs="?", help="Preset JSON path")
    p_pre.set_defaults(func=cmd_preset)

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not getattr(args, "command", None):
        if sys.stdin.isatty():
            return cmd_wizard(args)
        parser.print_help()
        return 0
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
