"""Reproducible TLC gate. All downloaded tools and generated evidence stay outside source."""

import argparse
import hashlib
import json
import shutil
import subprocess
import urllib.request
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MODELS = ROOT / "verification" / "tla"
TLC_VERSION = "1.8.0"
TLC_SHA256 = "28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b"
TLC_URL = f"https://github.com/tlaplus/tlaplus/releases/download/v{TLC_VERSION}/tla2tools.jar"


def verified_jar(cache):
    cache.mkdir(parents=True, exist_ok=True)
    jar = cache / f"tla2tools-{TLC_VERSION}.jar"
    if not jar.exists():
        temporary = jar.with_suffix(".download")
        try:
            urllib.request.urlretrieve(TLC_URL, temporary)
            verify_digest(temporary)
            temporary.replace(jar)
        finally:
            temporary.unlink(missing_ok=True)
    verify_digest(jar)
    return jar


def verify_digest(path):
    actual = hashlib.sha256(path.read_bytes()).hexdigest()
    if actual != TLC_SHA256:
        raise ValueError(f"TLC checksum mismatch for {path}: {actual}")


def check_result(code, text, violation=None):
    if violation:
        expected_code, marker = violation
        has_trace = "counter" in text.lower() or "behavior up to" in text
        if code != expected_code or marker not in text or not has_trace:
            raise RuntimeError(f"Expected TLC counterexample {marker!r}, got exit {code}")
    elif (
        code != 0
        or "Model checking completed. No error has been found." not in text
        or "0 states left on queue" not in text
    ):
        raise RuntimeError(f"TLC search did not complete successfully (exit {code})")


def run_case(java, jar, artifacts, module, config, violation=None):
    case = artifacts / config
    case.mkdir()
    inputs = [MODELS / f"{module}.tla", MODELS / f"{config}.cfg"]
    # Relative imports resolve from this frozen input directory.
    for source in MODELS.glob("*.tla"):
        shutil.copy2(source, case / source.name)
    shutil.copy2(inputs[1], case / inputs[1].name)
    command = [
        java, "-XX:+UseParallelGC", "-Xmx2g", "-cp", str(jar),
        "tlc2.TLC", "-workers", "2", "-seed", "1", "-fp", "0",
        "-noGenerateSpecTE", "-metadir", str(case / "states"),
    ]
    command += ["-config", f"{config}.cfg", f"{module}.tla"]
    with (case / "tlc.log").open("w", encoding="utf-8") as log:
        result = subprocess.run(command, cwd=case, stdout=log, stderr=subprocess.STDOUT)
    text = (case / "tlc.log").read_text(encoding="utf-8")
    (case / "result.json").write_text(json.dumps({
        "command": command,
        "exit_code": result.returncode,
        "expected_violation": violation,
        "sha256": {p.name: hashlib.sha256((case / p.name).read_bytes()).hexdigest() for p in inputs},
    }, indent=2) + "\n", encoding="utf-8")
    check_result(result.returncode, text, violation)
    print(f"{config}: {'expected counterexample' if violation else 'passed'}", flush=True)
    return case


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=["smoke", "full"], default="smoke")
    parser.add_argument("--cache", required=True, type=Path)
    parser.add_argument("--artifacts", required=True, type=Path)
    parser.add_argument("--java", default="java")
    args = parser.parse_args()
    artifacts = args.artifacts.resolve()
    artifacts.mkdir(parents=True, exist_ok=False)
    jar = verified_jar(args.cache.resolve())
    (artifacts / "tools.json").write_text(json.dumps({
        "tlc_version": TLC_VERSION, "tlc_sha256": TLC_SHA256, "tlc_url": TLC_URL,
    }, indent=2) + "\n", encoding="utf-8")
    with (artifacts / "java.log").open("w", encoding="utf-8") as log:
        subprocess.run([args.java, "-version"], stdout=log, stderr=subprocess.STDOUT, check=True)
    profile = "RetentionLeases" if args.profile == "full" else "RetentionLeasesSmoke"
    run_case(args.java, jar, artifacts, "RetentionLeases", profile)
    run_case(args.java, jar, artifacts, "RetentionLeases", "IgnoreLeaseProtection",
             (12, "Invariant ActiveLeaseRecordsPresent is violated"))
    run_case(args.java, jar, artifacts, "RetentionLeases", "SkipCursorRewind",
             (13, "Temporal property ReclamationProgress was violated"))
    for module, fault, marker in [
        ("LeaseCommands", "LostReclaimHint", "ReclaimReachable"),
        ("SnapshotOwnership", "CollectStagingPayload", "ReferencedPayloadsExist"),
        ("VoterReplacement", "IgnorePendingLearner", "AbortIsClean"),
    ]:
        case = run_case(args.java, jar, artifacts, module, module)
        if module == "LeaseCommands":
            from scripts.tla_traces import export_traces
            export_traces(case / "tlc.log", artifacts / "lease-traces.json", case)
        run_case(args.java, jar, artifacts, module, fault,
                 (12, f"Invariant {marker} is violated"))
    run_case(args.java, jar, artifacts, "SnapshotOwnership", "PublishIncompleteSnapshot",
             (12, "Invariant PublicationComplete is violated"))
    (artifacts / "SUCCESS").write_text("All TLC cases completed as expected.\n", encoding="utf-8")


if __name__ == "__main__":
    main()
