#!/usr/bin/env python3
"""Select both sides of a deletion from a later full base, without a manual tick."""
import argparse
import contextlib
import secrets
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import shutil
import tempfile
import time
from urllib.request import Request, urlopen

from drill import Archive
from exercise import Members, command


def read_balances(cluster):
    # Independent public reads enter through two different members.
    return {
        "bank0": cluster.query("bank0", "counter", "balance", member=0),
        "bank1": cluster.query("bank1", "counter", "balance", member=1),
    }


def transfer_response(cluster, key, amount):
    request = Request(cluster.url(2) + "/v1/transaction",
                      data=json.dumps(cluster.transfer_body(key, amount)).encode(),
                      headers={"Content-Type": "application/json",
                               "Authorization": "Bearer " + cluster.env["FLOWER_ADMIN_TOKEN"]})
    with urlopen(request, timeout=15) as response:
        return {"http_status": response.status, "body": json.load(response)}


def verify_replacement(cluster, present, original_payment):
    before = read_balances(cluster)
    assert before == {"bank0": 83, "bank1": 17}, before
    document = cluster.query("bank0", "words.pending", "document", member=1)
    if present:
        assert document["input"] == {"text": "original"}, document
    else:
        assert document is None, document
    audit = cluster.query("bank1", "words.pending", "audit", member=2)
    assert audit["input"] == {"text": "legitimate"}, audit

    retry = transfer_response(cluster, "payment", 17)
    assert retry["http_status"] == 200 and retry["body"]["ok"] is True, retry
    assert retry["body"]["duplicate"] is True, retry
    assert retry["body"]["value"] == original_payment["value"], retry
    after_retry = read_balances(cluster)
    assert after_retry == before, after_retry

    fresh = transfer_response(cluster, "fresh", 2)
    assert fresh["http_status"] == 200 and fresh["body"]["ok"] is True, fresh
    assert fresh["body"]["duplicate"] is False, fresh
    assert fresh["body"]["value"] == [81, 19], fresh
    after_fresh = read_balances(cluster)
    assert after_fresh == {"bank0": 81, "bank1": 19}, after_fresh
    return {
        "present": document is not None, "retry": retry["body"]["value"],
        "next": fresh["body"]["value"], "document": document, "audit": audit,
        "balances_before_retry": before, "balances_after_retry": after_retry,
        "balances_after_fresh": after_fresh, "source_payment": original_payment,
        "retry_response": retry, "fresh_response": fresh,
    }


def run(binary, guest, root, backup_url=None, s3_env=None, wait_for_collection=False, legacy_planner=None):
    source = Members(binary,root/"source",3)
    source.env.update(s3_env or {})
    archive = Archive(binary,root,source.env,backup_url)
    source.options += ["--multi-group-recovery",*archive.store_args,
                       "--keystore",str(archive.key),"--kek-file",str(archive.kek)]
    try:
        source.start()
        source.create(2,guest)
        source.mutate("bank0","add",{"name":"balance","by":100},"fund")
        source.mutate("bank0","put",{"id":"document","text":"original"},"put")
        archive.run("create","--endpoint",source.url(0),"--point","a"*32)
        payment = source.transfer_lost_reply("payment", 17)
        assert payment["ok"] is True and payment["duplicate"] is False, payment
        assert payment["value"] == [83, 17], payment
        source.mutate("bank1","put",{"id":"audit","text":"legitimate"},"add-audit")
        deleted=source.mutate("bank0","remove","document","delete")["position"]
        if wait_for_collection:
            # Give the production resolver one full 60-second collection period.
            time.sleep(65)
        second=archive.run("create","--endpoint",source.url(0),"--point","b"*32)
        assert second["previous_base_indices"] is not None, second
    finally:
        source.stop()
    shutil.rmtree(source.root)
    assert archive.run("status")["latest"]["token"] == second["token"]
    evidence = {}
    if wait_for_collection:
        timeline = archive.run("timeline", "--token", second["token"], "--group", "g0")
        collected = [e["index"] for e in timeline["events"]
                     if e["kind"] == "collect" and deleted < e["index"] <= second["base_indices"]["g0"]]
        assert collected, ("no transaction collection between deletion and second base", timeline)
        evidence["collection_after_deletion"] = collected
    for selector, present in [("--before",True),("--through",False)]:
        replacement=Members(binary,root/selector[2:],3,restored=True)
        peers=replacement.root/"peers.json"
        peers.write_text(json.dumps(replacement.peers()))
        plan=replacement.root/"restore.plan"
        info=archive.run("plan","--token",second["token"],selector,f"g0@{deleted}",
                         "--peers",peers,"--out",plan)
        assert info["resolved"]["positions"]["g0"]==deleted-int(present)
        archive.run("verify","--plan",plan)
        compatibility = {}
        if legacy_planner and present:
            old_plan = replacement.root / "version-1.plan"
            args = archive.argv("plan", "--token", second["token"], selector, f"g0@{deleted}",
                                "--peers", peers, "--out", old_plan)
            original = json.loads(command([str(legacy_planner), *args[1:]], archive.env))
            restored = archive.run("verify", "--plan", old_plan)
            assert "route" not in original, "supply a version 1 planner"
            assert original["resolved"] == restored["resolved"] == info["resolved"]
            compatibility["version_1_slice"] = {"verified": True, "positions": restored["resolved"]["positions"]}
        def install(i):
            archive.run("restore","--plan",plan,"--member",str(i+1),"--dir",replacement.directory(i))
        with ThreadPoolExecutor(3) as pool:
            list(pool.map(install,range(3)))
        try:
            replacement.start()
            observed = verify_replacement(replacement, present, payment)
            print(json.dumps({"selector": selector, "deletion_index": deleted,
                              "positions": info["resolved"]["positions"], **evidence, **compatibility, **observed}), flush=True)
        finally:
            replacement.stop()


@contextlib.contextmanager
def local_s3():
    """Signed S3 HTTP with complete URL prefixes and no external bucket."""
    import boto3
    from moto.server import ThreadedMotoServer

    service = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    service.start()
    try:
        host, port = service.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        region, bucket = "us-east-1", "flower-test"
        access_key, secret_key = secrets.token_hex(16), secrets.token_hex(32)
        s3 = boto3.client("s3", endpoint_url=endpoint, region_name=region,
                          aws_access_key_id=access_key, aws_secret_access_key=secret_key)
        s3.create_bucket(Bucket=bucket)
        yield f"s3://{bucket}/distributed/prefix", {
            "FLOWER_BACKUP_S3_ENDPOINT": endpoint, "FLOWER_BACKUP_S3_REGION": region,
            "FLOWER_BACKUP_S3_ADDRESSING": "path", "FLOWER_BACKUP_S3_ACCESS_KEY_ID": access_key,
            "FLOWER_BACKUP_S3_SECRET_ACCESS_KEY": secret_key,
        }
        for directory in ["flower-recovery/v1/global", "flower-recovery/v1/base",
                          "groups/g0/flower-recovery/v1/base", "groups/g1/flower-recovery/v1/base"]:
            prefix = "distributed/prefix/" + directory + "/"
            reply = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
            assert reply["KeyCount"] == 1, prefix
    finally:
        service.stop()


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--server",required=True,type=Path)
    cli.add_argument("--guest",required=True,type=Path)
    cli.add_argument("--wait-for-collection", action="store_true",
                     help="wait for periodic transaction collection after deletion and verify its archived index")
    cli.add_argument("--legacy-planner", type=Path, help="also verify a version 1 sliced plan issued by this earlier executable")
    storage=cli.add_mutually_exclusive_group()
    storage.add_argument("--backup-url", help="S3 archive URL for a dedicated test bucket")
    storage.add_argument("--local-s3", action="store_true", help="start a local Moto S3 service")
    args=cli.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-two-bases-") as tmp:
        backend = local_s3() if args.local_s3 else contextlib.nullcontext((args.backup_url, {}))
        with backend as (url, s3_env):
            run(args.server.resolve(),args.guest.resolve(),Path(tmp),url,s3_env,args.wait_for_collection,
                args.legacy_planner.resolve(strict=True) if args.legacy_planner else None)
