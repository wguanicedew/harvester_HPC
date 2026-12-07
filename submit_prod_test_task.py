#!/usr/bin/env python
"""Submit an ATLAS production *test* task (Sim_tf simulation), modelled on task 54035254
(https://bigpanda.cern.ch/task/54035254/: MC23e, AP_VALI, simul, gshare Validation, output scope
mc23_valid, run on NERSC_Perlmutter_IRI), to an HPC queue such as NERSC_Perlmutter_IRI or
ALCF_Crux_IRI, with panda-client's Client.insertTaskParams.

It uses that task's parameters (Sim_tf.py in the atlas/athsimulation:24.0.42.sw23-0 container,
8 cores, 10 events per job, 3 attempts) with a new task name and output datasets and files with a
unique suffix, and a limited number of events (--nEvents, default 40 = 4 jobs, as the task).

    python submit_prod_test_task.py --site NERSC_Perlmutter_IRI --nEvents 40 -v
    python submit_prod_test_task.py --site ALCF_Crux_IRI --dryRun

Requirements as for submit_prod_task.py: panda-client and its environment (PANDA_URL_SSL,
X509_USER_PROXY with /atlas/usatlas/Role=production or /atlas/Role=production, ...).
The input EVNT dataset must be readable from the site: JEDI asks Rucio to transfer it to the
site's (or nucleus') storage, so the queue needs a configured RSE.
"""

import argparse
import json
import re
import shlex
import sys
import uuid

# ---------------------------------------------------------------- task 54035254
REF_TASK = 54035254
IN_SCOPE = "mc23_13p6TeV"
IN_DS = "mc23_13p6TeV.801115.P8B_A14_CTEQ6L1_Jpsi1S_mu6mu4.merge.EVNT.e8542_e8586_tid41940770_00"
OUT_PROJECT = "mc23_valid"
DSID = "801115"
PHYS_SHORT = "P8B_A14_CTEQ6L1_Jpsi1S_mu6mu4"
TAGS = "e8542_e8586_s4369"
CONSTANT_ARGS = [
    "--AMITag=s4369",
    '--CA "all:True"',
    '--conditionsTag "default:OFLCOND-MC23-SDR-RUN3-04"',
    '--geometryVersion="default:ATLAS-R3S-2021-03-02-00"',
    "--multithreaded=True",
    '--postInclude "default:PyJobTransforms.UseFrontier"',
    '--preInclude "EVNTtoHITS:Campaigns.MC23eSimulationMultipleIoV"',
    "--runNumber=801115",
    "--simulator=FullG4MT_QS",
]


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--site", required=True, help="PanDA queue, e.g. NERSC_Perlmutter_IRI or ALCF_Crux_IRI")
    p.add_argument("--nEvents", type=int, default=40, help="events to process in total (default: 40, i.e. 4 jobs, as the reference task)")
    p.add_argument("--nEventsPerJob", type=int, default=10, help="events per job (default: 10, as the reference task)")
    p.add_argument("--nFiles", type=int, default=1, help="input EVNT files to use (default: 1)")
    p.add_argument("--inputOffset", type=int, default=19, help="input files to skip (default: 19, as the reference task)")
    p.add_argument("--inDS", default=f"{IN_SCOPE}:{IN_DS}", help="input EVNT dataset (default: the reference task's)")
    p.add_argument("--nCore", type=int, default=None, help="cores per job (default: 64 for ALCF queues, a quarter of a 256-core Crux node; else 8)")
    p.add_argument(
        "--outScope",
        default="mc23_valid",
        help="scope of the output datasets (default: mc23_valid, as the reference task; needs production Rucio rights, else use panda)",
    )
    p.add_argument("--suffix", default=None, help="unique suffix of the task and output dataset names (default: a short uuid)")
    p.add_argument("--gshare", default="Validation")
    p.add_argument("--workingGroup", default="AP_VALI")
    p.add_argument("--campaign", default="MC23:MC23e")
    p.add_argument("--taskPriority", type=int, default=575)
    p.add_argument("--maxAttempt", type=int, default=3, help="attempts per job (default: 3, as the reference task)")
    p.add_argument("--maxFailure", type=int, default=3, help="failures per file (default: 3, as the reference task)")
    p.add_argument("--container", default="atlas/athsimulation:24.0.42.sw23-0")
    p.add_argument(
        "--noContainer",
        action="store_true",
        help="do not set container_name: the pilot then runs the payload without a container (needs the release on CVMFS for the host OS)",
    )
    p.add_argument("--outToken", default="ATLASDATADISK", help="storage token of HITS (default: ATLASDATADISK; '' for the site default)")
    p.add_argument(
        "--outRSE",
        default=None,
        help="RSE for HITS, e.g. BNL-OSG2_DATADISK: sets the token to dst:<RSE>; it must belong to the nucleus, so use with --nucleus",
    )
    p.add_argument(
        "--nucleus",
        default=None,
        help="nucleus (ATLAS site name in CRIC, e.g. BNL-ATLAS, not an RSE) to pin the task to; default: chosen by JEDI task brokerage",
    )
    p.add_argument("--skipScout", action="store_true", help="skip scout jobs")
    p.add_argument("--dryRun", action="store_true", help="print the task parameters, do not submit")
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args(argv)
    if args.nCore is None:
        args.nCore = 64 if args.site.startswith("ALCF_") else 8
    return args


def build_task_params(args):
    suffix = args.suffix or uuid.uuid4().hex[:8]
    # Rucio's ATLAS naming convention allows at most 6 fields
    # (<project>.<run_number>.<stream_name>.<prod_step>.<datatype>[.<version>]), so the suffix goes
    # into the version field: ..._s4369_test_<suffix> (like ProdSys' ..._s4369_tid<taskID>_00)
    version = f"{TAGS}_test_{suffix}"
    task_name = f"{OUT_PROJECT}.{DSID}.{PHYS_SHORT}.simul.{version}"
    out_ds = f"{args.outScope}.{DSID}.{PHYS_SHORT}.simul.HITS.{version}"
    log_ds = f"{args.outScope}.{DSID}.{PHYS_SHORT}.simul.log.{version}"

    output = {
        "type": "template",
        "param_type": "output",
        # JEDI substitutes $JEDITASKID only for non-managed tasks (ProdSys writes the real task ID),
        # so file names carry the unique suffix instead
        "value": f"--outputHITSFile=HITS.test_{suffix}._${{SN}}.pool.root",
        "dataset": out_ds,
        "offset": 0,
    }
    if args.outRSE:
        output["token"] = f"dst:{args.outRSE}"
    elif args.outToken:
        output["token"] = args.outToken

    job_params = [{"type": "constant", "value": c} for c in CONSTANT_ARGS]
    job_params += [
        {"type": "template", "param_type": "input", "value": "--inputEVNTFile=${IN_EVNT/L}", "dataset": args.inDS, "offset": args.inputOffset},
        {"type": "template", "param_type": "number", "value": "--firstEvent=${FIRSTEVENT}", "offset": 0},
        {"type": "template", "param_type": "number", "value": "--maxEvents=${MAXEVENTS}"},
        {"type": "template", "param_type": "number", "value": "--skipEvents=${SKIPEVENTS}"},
        output,
        {"type": "template", "param_type": "pseudo_input", "value": "--jobNumber=${SEQNUMBER}", "dataset": "seq_number", "offset": 0},
        {"type": "template", "param_type": "pseudo_input", "value": "--randomSeed=${SEQNUMBER}", "dataset": "seq_number", "offset": 20},
    ]

    t = {
        # identity and accounting
        "taskName": task_name,
        "vo": "atlas",
        "prodSourceLabel": "managed",
        "taskType": "prod",
        "processingType": "simul",
        "workingGroup": args.workingGroup,
        "campaign": args.campaign,
        "gshare": args.gshare,
        "taskPriority": args.taskPriority,
        "cloud": "WORLD",
        "site": args.site,
        # software
        "transPath": "Sim_tf.py",
        "transHome": "AthSimulation-24.0.42",
        "transUses": "Atlas-24.0.42",
        "architecture": "x86_64-el9-gcc13-opt",
        # resources (as the reference task)
        "coreCount": args.nCore,
        "mergeCoreCount": 1,
        "baseRamCount": 2200,
        "ramCount": 150,
        "ramUnit": "MBPerCore",
        "cpuTime": 1500,
        "cpuTimeUnit": "HS06sPerEvent",
        # splitting: nEventsPerJob events from nEventsPerInputFile-event EVNT files, nEvents in total
        "nEventsPerInputFile": 10000,
        "nEventsPerJob": args.nEventsPerJob,
        "nEvents": args.nEvents,
        "nFiles": args.nFiles,
        # retries and completion
        "maxAttempt": args.maxAttempt,
        "maxFailure": args.maxFailure,
        "esConvertible": False,
        "noWaitParent": True,
        "useExhausted": True,
        "cliParams": shlex.join(sys.argv),
        # outputs
        "log": {
            "type": "template",
            "param_type": "log",
            "value": f"log.test_{suffix}._${{SN}}.job.log.tgz",
            "dataset": log_ds,
            "offset": 0,
            "token": "ddd:.*DATADISK",
            "destination": "(type=DATADISK)\\(dontkeeplog=True)",
            "transient": False,
        },
        "jobParameters": job_params,
    }
    if not args.noContainer:
        t["container_name"] = args.container
    if args.nucleus:
        t["nucleus"] = args.nucleus
    if args.skipScout:
        t["skipScout"] = True
    return t


def parse_task_id(ret):
    """jediTaskID from insertTaskParams' message, as iDDS does; None if not found."""
    m = re.search(r"jediTaskID=(\d+)", str(ret))
    return int(m.group(1)) if m else None


def main(argv=None):
    args = parse_args(argv)
    if args.nEvents % args.nEventsPerJob:
        print(f"WARNING: nEvents={args.nEvents} is not a multiple of nEventsPerJob={args.nEventsPerJob}", file=sys.stderr)
    task_params = build_task_params(args)
    if args.verbose or args.dryRun:
        print(json.dumps(task_params, indent=2))
    if args.dryRun:
        return 0
    try:
        from pandaclient import Client
    except ImportError:
        sys.exit("panda-client is not installed: pip install panda-client")

    ret = Client.insertTaskParams(task_params, verbose=args.verbose)
    status, result = ret[0], ret[1] if len(ret) > 1 else None
    ok = status == 0 and isinstance(result, (list, tuple)) and result[0] in (0, True)
    if not ok:
        print(f"ERROR: task submission failed: {ret}", file=sys.stderr)
        return 1
    task_id = parse_task_id(result[1])
    print(f"submitted: jediTaskID={task_id} taskName={task_params['taskName']} site={args.site} (modelled on task {REF_TASK})")
    if task_id:
        print(f"monitor: https://bigpanda.cern.ch/task/{task_id}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
