#!/usr/bin/env python
"""Submit a PanDA *production* task with panda-client's Client.insertTaskParams.

It gives the same job-side result as

    prun --noBuild --site NERSC_Perlmutter_IRI --exec "pwd; ls; echo Hello-world > myout.txt" \
         --outDS user.wguan.`uuidgen` --nJobs 3 --output myout.txt -v --nCore 8 --maxWalltime 1

but as a production task (prodSourceLabel=managed, taskType=prod) instead of a user analysis
task: no sandbox upload and no build step; the jobs run --exec with runGen (the transformation
prun uses), which renames the --output files to the LFNs JEDI generates, and the pilot stages
them out to <outDS>_<file>/ and the job log to <outDS>.log/.

    python submit_prod_task.py --site NERSC_Perlmutter_IRI \
        --exec "pwd; ls; echo Hello-world > myout.txt" --output myout.txt \
        --nJobs 3 --nCore 8 --maxWalltime 1 --gshare Validation

Requirements:
  * panda-client (pip install panda-client) and its environment: PANDA_URL_SSL / PANDA_URL,
    and X509_USER_PROXY or PANDA_AUTH=oidc, PANDA_AUTH_VO, ...
  * a PanDA production role (a "/<vo>/Role=production" FQAN or a DN in the server's
    production_dns). Without it the PanDA server turns the task into an analysis task
    (taskType=anal, userName=<your DN>) and rejects prodSourceLabel=managed in workflows.

Use --dryRun to print the task parameters without submitting.
Based on pandajedi/jeditest/addNonAtlasTask*.py (panda-server), iDDS DomaPanDAWork and prun.
"""

import argparse
import json
import re
import shlex
import sys
import urllib.parse
import uuid

# transformation that runs --exec, as for prun; the pilot downloads it (an http(s) transPath)
RUNGEN_URL = "https://pandaserver.cern.ch:25443/trf/user/runGen-00-00-02"


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--site", required=True, help="PanDA queue, e.g. NERSC_Perlmutter_IRI or ALCF_Crux_IRI")
    p.add_argument("--exec", dest="exec_str", required=True, help='command to run, e.g. "pwd; ls; echo Hello-world > myout.txt"')
    p.add_argument("--outDS", default=None, help="output dataset base name (default: panda.<user or test>.<uuid>)")
    p.add_argument("--output", default="", help="comma-separated output files produced by --exec, e.g. myout.txt")
    p.add_argument("--nJobs", type=int, default=1, help="number of jobs (default: 1)")
    p.add_argument("--nCore", type=int, default=1, help="cores per job (default: 1)")
    p.add_argument("--maxWalltime", type=int, default=0, help="max walltime per job in hours (default: not set)")
    p.add_argument("--ramCount", type=int, default=0, help="memory per core in MB (default: not set)")
    p.add_argument("--vo", default="atlas")
    p.add_argument("--prodSourceLabel", default="managed")
    p.add_argument("--taskType", default="prod")
    p.add_argument("--processingType", default="panda-prod-exec")
    p.add_argument("--workingGroup", default=None, help="e.g. AP_REPR (default: not set)")
    p.add_argument(
        "--gshare",
        default=None,
        help="global share, a leaf share of the PanDA instance, e.g. Validation. Without it JEDI derives the share "
        "from prodSourceLabel/workingGroup/campaign/processingType/transPath/site, and a production task matching "
        "none fails with 'task definition does not match any global share'",
    )
    p.add_argument("--campaign", default=None, help="campaign (also used to match a global share)")
    p.add_argument("--userName", default=None, help="task owner (kept only with a production role)")
    p.add_argument("--taskPriority", type=int, default=900)
    p.add_argument("--maxAttempt", type=int, default=3, help="attempts per job (default: 3)")
    p.add_argument("--destSE", default="", help="destination RSE of the outputs and log (default: the site's)")
    p.add_argument("--transPath", default=RUNGEN_URL, help=f"transformation (default: {RUNGEN_URL})")
    p.add_argument("--sourceURL", default=None, help="PanDA server for runGen (default: from panda-client's PANDA_URL_SSL)")
    p.add_argument("--skipScout", action="store_true", help="skip scout jobs")
    p.add_argument("--dryRun", action="store_true", help="print the task parameters, do not submit")
    p.add_argument("-v", "--verbose", action="store_true")
    return p.parse_args(argv)


def source_url(base_url_ssl):
    """https://host:port of the PanDA server URL, as prun sets sourceURL."""
    m = re.search(r"(https?://[^/]+)/", base_url_ssl + "/")
    return m.group(1) if m else None


def output_job_params(out_ds, outputs, dest_se, uid):
    """Output templates (hidden) and runGen's -o map {produced file: LFN}, as prun --outputs."""
    params, out_map = [], {}
    prefix = ".".join(out_ds.split(".")[:2]) if len(out_ds.split(".")) > 2 else out_ds
    for name in [o.strip() for o in outputs.split(",") if o.strip()]:
        if "/" in name or "*" in name:
            sys.exit(f"output file name {name!r}: no '/' or wildcards")
        # JEDI substitutes $JEDITASKID only for non-managed tasks, so use a unique id instead
        lfn = f"{prefix}.{uid}._${{SN/P}}.{name}"
        dataset = f"{out_ds}_{name}/"
        item = {"type": "template", "param_type": "output", "value": lfn, "dataset": dataset, "container": dataset, "hidden": True}
        if dest_se:
            item["destination"] = dest_se
        params.append(item)
        out_map[name] = lfn
    if out_map:
        params.append({"type": "constant", "value": f'-o "{out_map!s}"'})
    return params


def build_task_params(args, base_url_ssl):
    out_ds = (args.outDS or f"panda.{args.userName or 'test'}.{uuid.uuid4()}").rstrip("/")
    log_ds = f"{out_ds}.log/"
    # unique id in the file names ($JEDITASKID is not substituted for managed tasks)
    uid = uuid.uuid4().hex[:8]
    surl = args.sourceURL or source_url(base_url_ssl)

    t = {
        "taskName": out_ds,
        "uniqueTaskName": True,
        "vo": args.vo,
        "prodSourceLabel": args.prodSourceLabel,
        "taskType": args.taskType,
        "processingType": args.processingType,
        "taskPriority": args.taskPriority,
        "site": args.site,
        "cloud": None,
        "architecture": "",
        "transUses": "",
        "transHome": None,
        "transPath": args.transPath,
        "sourceURL": surl,
        # no input: one "event" per job, nJobs jobs (as prun without --inDS)
        "noInput": True,
        "nEvents": max(1, args.nJobs),
        "nEventsPerJob": 1,
        "coreCount": args.nCore,
        "maxAttempt": args.maxAttempt,
        "maxFailure": args.maxAttempt,
        "log": {
            "type": "template",
            "param_type": "log",
            "dataset": log_ds,
            "container": log_ds,
            "value": f"{log_ds[:-1]}.{uid}.${{SN}}.log.tgz",
        },
        "cliParams": shlex.join(sys.argv),
    }
    if args.userName:
        t["userName"] = args.userName
    if args.workingGroup:
        t["workingGroup"] = args.workingGroup
    if args.gshare:
        # an explicit share, as ProdSys sets; JEDI uses it if it is a valid leaf share
        t["gshare"] = args.gshare
    if args.campaign:
        t["campaign"] = args.campaign
    if args.maxWalltime > 0:
        t["maxWalltime"] = args.maxWalltime
    if args.ramCount > 0:
        t["ramCount"] = args.ramCount
        t["ramUnit"] = "MBPerCoreFixed"
    if args.skipScout:
        t["skipScout"] = True
    if args.destSE:
        t["log"]["destination"] = args.destSE

    # runGen arguments, in the order prun gives them (no -a/-l: nothing to download)
    job_params = [
        {"type": "constant", "value": '-j "" --sourceURL ${SURL}'},
        {"type": "constant", "value": "-r ."},
    ]
    job_params += output_job_params(out_ds, args.output, args.destSE, uid)
    job_params.append({"type": "constant", "value": f'-p "{urllib.parse.quote(args.exec_str)}"'})
    t["jobParameters"] = job_params
    return t


def parse_task_id(ret):
    """jediTaskID from insertTaskParams' (status, (ok, message)), as iDDS does; None if not found."""
    m = re.search(r"jediTaskID=(\d+)", str(ret))
    return int(m.group(1)) if m else None


def main(argv=None):
    args = parse_args(argv)
    try:
        from pandaclient import Client
    except ImportError:
        sys.exit("panda-client is not installed: pip install panda-client")

    task_params = build_task_params(args, Client.baseURLSSL)
    if args.prodSourceLabel == "managed" and not args.gshare:
        print(
            "WARNING: no --gshare: JEDI must match a global share from the task definition, else the task fails "
            "with 'task definition does not match any global share'",
            file=sys.stderr,
        )
    if args.verbose or args.dryRun:
        print(json.dumps(task_params, indent=2))
    if args.dryRun:
        return 0

    ret = Client.insertTaskParams(task_params, verbose=args.verbose)
    status, result = ret[0], ret[1] if len(ret) > 1 else None
    ok = status == 0 and isinstance(result, (list, tuple)) and result[0] in (0, True)
    if not ok:
        print(f"ERROR: task submission failed: {ret}", file=sys.stderr)
        return 1
    task_id = parse_task_id(result[1])
    print(f"submitted: jediTaskID={task_id} taskName={task_params['taskName']} site={args.site}")
    print(f"outputs: {[p['dataset'] for p in task_params['jobParameters'] if p.get('param_type') == 'output']} log: {task_params['log']['dataset']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
