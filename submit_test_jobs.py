#!/usr/bin/env python
"""Submit ATLAS Sim_tf test *jobs* directly to an HPC queue (no JEDI task), with
panda-client's Client.submitJobs.

The jobs have the same payload as submit_prod_test_task.py (modelled on task 54035254: Sim_tf.py
in atlas/athsimulation:24.0.42.sw23-0, 8 cores, 10 events per job), but they skip JEDI: no task
or job brokerage runs, so its site checks (e.g. "output endpoints cannot send out files over WAN,
read_wan is not ON criteria=-read_wan_blacklist") do not apply. The PanDA server stores the jobs
with computingSite as given, and its Setupper then
  - makes a _dis dataset and a Rucio rule to bring the input EVNT file to the site's input RSE,
  - registers the output and log datasets (and the _sub datasets at the site's output RSE); with
    --outRSE the original datasets are placed at that RSE (token dst:<RSE>).

    python submit_test_jobs.py --site ALCF_Crux_IRI --nJobs 1 --outRSE BNL-OSG2_DATADISK -v
    python submit_test_jobs.py --site ALCF_Crux_IRI --dryRun

Requirements: panda-client (for JobSpec, FileSpec and Client) and its environment (PANDA_URL_SSL,
X509_USER_PROXY with a production role for prodSourceLabel=managed); the Rucio client and a
valid Rucio account to look up the input files, unless they are given with --inputFile.
"""

import argparse
import json
import sys
import time
import uuid

from submit_prod_test_task import CONSTANT_ARGS, DSID, IN_DS, IN_SCOPE, PHYS_SHORT, REF_TASK, TAGS


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--site", required=True, help="PanDA queue, e.g. ALCF_Crux_IRI or NERSC_Perlmutter_IRI")
    p.add_argument("--nJobs", type=int, default=1, help="number of jobs (default: 1)")
    p.add_argument("--nEventsPerJob", type=int, default=10, help="events per job (default: 10, as the reference task)")
    p.add_argument("--nEventsPerInputFile", type=int, default=10000, help="events in each EVNT file (default: 10000)")
    p.add_argument("--inputOffset", type=int, default=19, help="input files to skip, in name order (default: 19, as the reference task)")
    p.add_argument("--inDS", default=f"{IN_SCOPE}:{IN_DS}", help="input EVNT dataset, scope:name (default: the reference task's)")
    p.add_argument(
        "--inputFile",
        action="append",
        default=[],
        metavar="LFN,GUID,BYTES,ADLER32",
        help="input file of --inDS, instead of looking it up in Rucio; repeat for more files (in order)",
    )
    p.add_argument("--nCore", type=int, default=None, help="cores per job (default: 64 for ALCF queues, a quarter of a 256-core Crux node; else 8)")
    p.add_argument(
        "--outScope",
        default="mc23_valid",
        help="scope of the output and log datasets (default: mc23_valid, as the reference task; needs production Rucio rights, else use panda)",
    )
    p.add_argument("--outRSE", default=None, help="RSE for the output and log datasets, e.g. BNL-OSG2_DATADISK (token dst:<RSE>)")
    p.add_argument("--outToken", default="ATLASDATADISK", help="storage token when --outRSE is not given (default: ATLASDATADISK)")
    p.add_argument(
        "--jediTaskID",
        type=int,
        default=None,
        help="task ID to label the jobs with, e.g. 54035254, so monitoring lists them under that task (default: none). "
        "It only labels them: JEDI does not count them in the task (they are not lockedby=jedi)",
    )
    p.add_argument("--suffix", default=None, help="unique suffix of the job and dataset names (default: a short uuid)")
    p.add_argument(
        "--prodSourceLabel",
        default="managed",
        help="managed (default; needs a production role) or test; the queue must pull this label (prodSourceLabel in panda_queueconfig)",
    )
    p.add_argument("--gshare", default="Validation")
    p.add_argument("--workingGroup", default="AP_VALI")
    p.add_argument("--priority", type=int, default=575)
    p.add_argument("--cloud", default="WORLD")
    p.add_argument("--container", default="atlas/athsimulation:24.0.42.sw23-0")
    p.add_argument(
        "--noContainer",
        action="store_true",
        help="do not set container_name: the pilot then runs the payload without a container (needs the release on CVMFS for the host OS)",
    )
    p.add_argument("--maxDiskCount", type=int, default=5000, help="scratch disk per job in MB (default: 5000)")
    p.add_argument("--maxWalltime", type=int, default=0, help="walltime limit in seconds (default: 0, the queue's)")
    p.add_argument("--dryRun", action="store_true", help="print the jobs, do not submit")
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args(argv)
    if args.nCore is None:
        args.nCore = 64 if args.site.startswith("ALCF_") else 8
    return args


def get_input_files(args, n_needed):
    """Input files from index inputOffset of the dataset, in name order: dicts with lfn, guid, fsize, adler32."""
    if args.inputFile:
        files = []
        for item in args.inputFile:
            lfn, guid, fsize, adler32 = item.split(",")
            files.append({"lfn": lfn, "guid": str(uuid.UUID(guid)), "fsize": int(fsize), "adler32": adler32})
        if len(files) < n_needed:
            sys.exit(f"ERROR: {n_needed} input files needed, {len(files)} given with --inputFile")
        return files[:n_needed]
    try:
        from rucio.client import Client as RucioClient
    except ImportError:
        sys.exit("the Rucio client is not installed: pip install rucio-clients, or give the input files with --inputFile")
    scope, name = args.inDS.split(":", 1)
    rows = sorted(RucioClient().list_files(scope, name), key=lambda r: r["name"])
    rows = rows[args.inputOffset : args.inputOffset + n_needed]
    if len(rows) < n_needed:
        sys.exit(f"ERROR: {args.inDS} has fewer than {args.inputOffset + n_needed} files")
    # Rucio GUIDs have no dashes; PanDA uses the dashed form
    return [{"lfn": r["name"], "guid": str(uuid.UUID(r["guid"])), "fsize": r["bytes"], "adler32": r["adler32"]} for r in rows]


def build_jobs(args):
    from pandaclient.FileSpec import FileSpec
    from pandaclient.JobSpec import JobSpec

    suffix = args.suffix or uuid.uuid4().hex[:8]
    version = f"{TAGS}_test_{suffix}"
    out_ds = f"{args.outScope}.{DSID}.{PHYS_SHORT}.simul.HITS.{version}"
    log_ds = f"{args.outScope}.{DSID}.{PHYS_SHORT}.simul.log.{version}"
    out_token = f"dst:{args.outRSE}" if args.outRSE else (args.outToken or "")
    in_scope, in_name = args.inDS.split(":", 1)

    # events of job i: [i*n, (i+1)*n) over the input files from inputOffset
    n_files = ((args.nJobs * args.nEventsPerJob) - 1) // args.nEventsPerInputFile + 1
    in_files = get_input_files(args, n_files)

    job_def_id = int(time.time()) % 100000
    jobs = []
    for i in range(args.nJobs):
        first = i * args.nEventsPerJob
        in_file = in_files[first // args.nEventsPerInputFile]
        skip = first % args.nEventsPerInputFile
        seq = i + 1
        hits_lfn = f"HITS.test_{suffix}._{seq:06d}.pool.root"
        log_lfn = f"log.test_{suffix}._{seq:06d}.job.log.tgz"

        job = JobSpec()
        job.jobDefinitionID = job_def_id
        if args.jediTaskID:
            job.jediTaskID = args.jediTaskID
            job.taskID = args.jediTaskID
        job.jobName = f"{args.outScope}.{DSID}.{PHYS_SHORT}.simul.{version}.{seq}"
        job.VO = "atlas"
        job.prodSourceLabel = args.prodSourceLabel
        job.job_label = "managed"
        job.processingType = "simul"
        job.transformation = "Sim_tf.py"
        job.homepackage = "AthSimulation/24.0.42"
        job.AtlasRelease = "Atlas-24.0.42"
        job.cmtConfig = "x86_64-el9-gcc13-opt"
        if not args.noContainer:
            job.container_name = args.container
        job.computingSite = args.site
        job.destinationSE = args.site
        job.cloud = args.cloud
        job.gshare = args.gshare
        job.workingGroup = args.workingGroup
        job.currentPriority = args.priority
        job.assignedPriority = args.priority
        job.coreCount = args.nCore
        job.minRamCount = 2200 + 150 * args.nCore  # baseRamCount + ramCount per core, as the reference task
        job.minRamUnit = "MB"
        job.maxDiskCount = args.maxDiskCount
        job.maxDiskUnit = "MB"
        if args.maxWalltime:
            job.maxWalltime = args.maxWalltime
        job.prodDBlock = in_name
        job.destinationDBlock = out_ds
        job.jobParameters = " ".join(
            CONSTANT_ARGS
            + [
                f"--inputEVNTFile={in_file['lfn']}",
                f"--firstEvent={first + 1}",
                f"--maxEvents={args.nEventsPerJob}",
                f"--skipEvents={skip}",
                f"--outputHITSFile={hits_lfn}",
                f"--jobNumber={seq}",
                f"--randomSeed={seq + 20}",
            ]
        )

        f_in = FileSpec()
        f_in.type = "input"
        f_in.lfn = in_file["lfn"]
        f_in.GUID = in_file["guid"]
        f_in.fsize = in_file["fsize"]
        f_in.checksum = f"ad:{in_file['adler32']}"
        f_in.scope = in_scope
        f_in.dataset = in_name
        f_in.prodDBlock = in_name
        job.addFile(f_in)

        for ftype, lfn, ds in (("output", hits_lfn, out_ds), ("log", log_lfn, log_ds)):
            f = FileSpec()
            f.type = ftype
            f.lfn = lfn
            f.scope = args.outScope
            f.dataset = ds
            f.destinationDBlock = ds
            f.destinationSE = args.site
            f.destinationDBlockToken = out_token
            job.addFile(f)
        jobs.append(job)
    return jobs, out_ds, log_ds


def describe(spec):
    """The attributes of a JobSpec or FileSpec that are set, as a dict."""
    return {a: getattr(spec, a) for a in spec._attributes if getattr(spec, a) not in (None, "NULL", "")}


def main(argv=None):
    args = parse_args(argv)
    jobs, out_ds, log_ds = build_jobs(args)
    if args.verbose or args.dryRun:
        for job in jobs:
            print(json.dumps(dict(describe(job), Files=[describe(f) for f in job.Files]), indent=2, default=str))
    if args.dryRun:
        return 0
    from pandaclient import Client

    status, result = Client.submitJobs(jobs, verbose=args.verbose)
    if status != 0 or not result:
        print(f"ERROR: job submission failed: status={status} result={result}", file=sys.stderr)
        return 1
    # newer servers wrap the answer in {"success", "message", "data"}
    if isinstance(result, dict):
        if not result.get("success"):
            print(f"ERROR: job submission failed: {result.get('message')}", file=sys.stderr)
            return 1
        result = result.get("data")
    panda_ids = [r[0] for r in result if r and r[0] not in (None, "NULL")]
    print(f"submitted {len(panda_ids)}/{len(jobs)} jobs to {args.site} (modelled on task {REF_TASK}): {panda_ids}")
    print(f"output: {out_ds}\nlog:    {log_ds}")
    for pid in panda_ids:
        print(f"monitor: https://bigpanda.cern.ch/job?pandaid={pid}")
    return 0 if len(panda_ids) == len(jobs) else 1


if __name__ == "__main__":
    sys.exit(main())
