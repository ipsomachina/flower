#!/usr/bin/env python3
"""Exercise the operator's key rotation, UTC selection and resume commands."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time

from drill import Archive
from exercise import Members, until


def check_slow_status(archive, observation_ms):
    """The freshness alarm includes the time spent waiting for live probes."""
    deadline_ms = time.time_ns() // 1_000_000 + 900
    limit = deadline_ms - observation_ms

    with ThreadPoolExecutor(1) as pool:
        with socket.create_server(("127.0.0.1", 0)) as listener:
            listener.settimeout(10)
            endpoint = f"http://127.0.0.1:{listener.getsockname()[1]}"
            call = pool.submit(subprocess.run, archive.argv("status", "--endpoint", endpoint,
                               "--max-age-ms", str(limit)), env=archive.env, text=True,
                               capture_output=True, timeout=20)
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(5)
                assert connection.recv(1), "expected a live probe"
                time.sleep(max(0, deadline_ms - time.time_ns() // 1_000_000) / 1000 + 0.05)
                released_ms = time.time_ns() // 1_000_000
        result = call.result()
    report = json.loads(result.stdout)
    assert report["groups"]["root"]["blocked"], report
    assert report["age_ms"] >= released_ms - observation_ms, report
    assert result.returncode and report["rpo_exceeded"] and report["age_ms"] > limit, report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path)
    args = parser.parse_args()
    binary, guest = args.server.resolve(), args.guest.resolve()
    with tempfile.TemporaryDirectory(prefix="flower-key-drill-") as tmp:
        root = Path(tmp)
        source = Members(binary, root/"source", 1)
        archive = Archive(binary, root, source.env)
        source.options += ["--multi-group-recovery","--backup-dir",str(archive.objects),
                           "--keystore",str(archive.key),"--kek-file",str(archive.kek)]
        peers = root/"peers.json"
        peers.write_text(json.dumps(source.peers()))
        plan = root/"point.plan"
        try:
            source.start()
            source.create(0,guest)
            source.mutate("bank0","add",{"name":"balance","by":19},"fund")
            until("root recovery history", lambda: source.api("/v1/admin/recovery/probe?group=root", {}))
            a=archive.run("create","--endpoint",source.url(0),"--clock-error-ms","0","--point","e"*32)
            until_ms=int(time.time()*1000)+5
            time.sleep(.025)
            b=archive.run("tick","--endpoint",source.url(0),"--clock-error-ms","0")
            if a["stable_utc_ms"] is not None:
                until_ms=a["stable_utc_ms"][0]
            elif b["stable_utc_ms"] is not None:
                a=b
                until_ms=b["stable_utc_ms"][0]
            else:
                assert a["positions"]==b["positions"],(a,b)
            iso=datetime.datetime.fromtimestamp(until_ms/1000,datetime.timezone.utc).isoformat(timespec="milliseconds")
            selected=archive.run("plan","--at-utc",iso,"--peers",peers,"--out",plan)
            assert selected["resolved"]["positions"]==a["positions"]
            live=archive.run("status","--endpoint",source.url(0))
            assert live["groups"]["root"]["live_lag_entries"]>=0
            check_slow_status(archive, b["observed_ms"][0])
            assert len(archive.run("list"))==2
            # Query offline so source availability cannot mask a stale archive.
            age = archive.run("status")["age_ms"]
            archive.run("status", "--max-age-ms", str(max(5000, age + 60000)))
            stale = subprocess.run(archive.argv("status", "--max-age-ms", "0"),
                                   env=archive.env, capture_output=True, text=True, timeout=30)
            assert stale.returncode and json.loads(stale.stdout)["rpo_exceeded"]

        finally:
            source.stop()
        rotated=archive.run("rotate","--group","root")
        assert rotated["current"]>rotated["previous"]
        passes=0
        while True:
            result=archive.run("reseal","--group","root","--budget","8")
            passes+=1
            if result["moved_objects"]==0:break
            assert passes<256
        archive.run("verify","--plan",plan)
        member=root/"new-member"
        archive.run("restore","--plan",plan,"--member","1","--dir",member)
        archive.run("resume","--plan",plan,"--member","1","--dir",member)
        print(json.dumps({"selected_utc":iso,"positions":a["positions"],"rotation":rotated,
                          "reseal_passes":passes,"resumed_member":1,"rpo_alarm":True}))


if __name__=="__main__":
    main()
