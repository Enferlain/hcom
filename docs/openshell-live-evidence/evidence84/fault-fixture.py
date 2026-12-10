"""Section 8.4 OMP fault fixture. All subprocesses use the disposable runtime and hcom state."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time

root = Path(__file__).resolve().parent.parent
project = Path.cwd()
path = Path.home()
evidence = Path(tempfile.mkdtemp(prefix="managed-omp-faults-", dir=root / "evidence84"))
print(f"evidence={evidence}", flush=True)
binary = project / "target/debug/hcom"
requester = "omp-requester"
source = root / "input83-omp"
state = Path(tempfile.mkdtemp(prefix="omp-host-", dir=evidence))
image = "localhost/hcom-section83-omp@" + (Path(__file__).with_name("image.digest")).read_text().strip()
env = {"PATH": f"{binary.parent}:{os.environ['PATH']}", "HOME": str(root / "host-home"),
       "HCOM_DIR": str(state), "LANG": "C.UTF-8"}
runtime_module = importlib.util.spec_from_file_location("rt", path / "Projects/openshell-eval/vm-patch-validation.py")
rt = importlib.util.module_from_spec(runtime_module)
runtime_module.loader.exec_module(rt)
rt.REPO = path / "Projects/openshell-eval/OpenShell-v0.1.11"
rt.CLI = root / "runtime82" / "target/debug/openshell"
rt.GATEWAY = root / "runtime82" / "target/debug/openshell-gateway"
rt.EVIDENCE = evidence
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    rt.PORT = sock.getsockname()[1]
private = tempfile.TemporaryDirectory(prefix="section83-omp-")
rt.ROOT = Path(private.name)
run = rt.Eval("section84-managed-omp")
podman = f"/run/user/{os.getuid()}/podman/podman.sock"
run.env.update(DOCKER_HOST=f"unix://{podman}", OPENSHELL_PODMAN_SOCKET=podman)
run.env["PATH"] = "/nix/store/g34yxdpqdinm5drqffi49qa307rl5csa-e2fsprogs-1.47.4-bin/bin:" + run.env["PATH"]
run.config.write_text(run.config.read_text().replace("[openshell.drivers.vm]\n",
    "[openshell.drivers.vm]\nvcpus = 3\nmem_mib = 2560\n"))
gateway = "section83"
policy = project / "docs/openshell-claude-zai/policy.yaml"
provider_profile = rt.ROOT / "provider.yaml"
provider_profile.write_text((Path(__file__).with_name("provider.yaml")).read_text())

records = []

def record(stage, **fields):
    records.append(dict(stage=stage, **fields))
    (evidence / "workflow.json").write_text(json.dumps(records, indent=2) + "\n")
    print(stage, flush=True)

def host(*args, check=True, timeout=220):
    task = subprocess.run([binary, *args], env=env, text=True, capture_output=True, timeout=timeout)
    if check and task.returncode:
        raise RuntimeError(f"hcom {args[:3]} failed: {task.stderr[:2000]} {task.stdout[:1000]}")
    return task

def host_json(*args, **kwargs):
    return json.loads(host(*args, **kwargs).stdout)

def git_shape(directory):
    def git(*args):
        return subprocess.check_output(["git", "-C", directory, *args])
    return {"head": git("rev-parse", "HEAD").decode().strip(),
            "status": git("status", "--porcelain=v1", "--untracked-files=normal").decode(),
            "index_sha256": hashlib.sha256(Path(git("rev-parse", "--path-format=absolute", "--git-path", "index").decode().strip()).read_bytes()).hexdigest()}

def until(label, action, duration=120):
    deadline = time.monotonic() + duration
    while time.monotonic() < deadline:
        got = action()
        if got:
            return got
        time.sleep(1)
    raise RuntimeError(f"deadline waiting for {label}")

def delete_exact(name, sandbox_id):
    run.cli("sandbox", "delete", "--expected-sandbox-id", sandbox_id, name)
    def absent():
        listing = json.loads(run.cli("sandbox", "list", "-o", "json").stdout)
        return (not listing.get("next_page_token") and
                not any(s["id"] == sandbox_id for s in listing["sandboxes"])
                and not (run.driver / "sandboxes" / sandbox_id).exists())
    until("captured VM removal", absent)
    record("cleanup", sandbox_id=sandbox_id, state_removed=True)

try:
    host_before = git_shape(project)
    seed_before = git_shape(source)
    run.config.write_text(run.config.read_text().replace(str(rt.REPO / "target/debug"), str(rt.CLI.parent)))
    run.start_gateway()
    run.cli("gateway", "add", run.endpoint, "--name", gateway, "--local")
    run.cli("sandbox", "create", "--name", "stdin-check", "--from", image, "--detach",
            "--no-tty", "--no-auto-providers", "--policy", str(policy), "-o", "json", timeout=200)
    cap = run.wait_phase("stdin-check", timeout=180)
    cli_args = [rt.CLI, "--gateway-endpoint", run.endpoint, "sandbox", "exec",
                "--no-tty", "--no-login-shell", "--env", "BASH_ENV=", "--env", "ENV=",
                "stdin-check", "--", "/usr/bin/wc", "-c"]
    allowance = 4 * 1024 * 1024
    measured = subprocess.run(cli_args, env=run.env, input=b"x" * allowance, capture_output=True, timeout=30)
    assert measured.returncode == 0 and int(measured.stdout) == allowance, measured.stderr.decode()[:500]
    record("runtime-stdin", bytes=allowance)
    tmp_probe = run.cli("sandbox", "exec", "--no-tty", "--no-login-shell", "stdin-check",
        "--", "python3", "-c",
        "import os; print([(k, os.getenv(k)) for k in ('TMPDIR','SQLITE_TMPDIR')]); "
        "print(os.stat('/var/tmp').st_mode, os.stat('/tmp').st_mode)", timeout=12)
    (evidence / "tmp-probe.txt").write_text(tmp_probe.stdout)
    delete_exact("stdin-check", cap["id"])

    proof = json.loads((path / ".local/state/hcom/openshell-adapter-vwmwdv1k/adapter-fixture.json").read_text())
    driver = root / "runtime82" / "target/debug/openshell-driver-vm"
    profile = proof["profile"] | dict(gateway=gateway, endpoint=run.endpoint,
        config_root=run.env["XDG_CONFIG_HOME"], state_root=run.env["XDG_STATE_HOME"],
        gateway_config=str(run.config), cli=str(rt.CLI), gateway_binary=str(rt.GATEWAY),
        driver_binary=str(driver))
    digest = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
    fit = proof["receipt"]["fingerprint"] | dict(gateway=gateway, endpoint=run.endpoint,
        configuration_sha256=digest(run.config), cli_sha256=digest(rt.CLI),
        gateway_sha256=digest(rt.GATEWAY), driver_sha256=digest(driver),
        cli_version=subprocess.check_output([rt.CLI, "--version"], env=run.env, text=True).strip(), gateway_version="0.1.11", driver_version="0.1.11")
    runtime = state / "runtime.json"
    runtime.write_text(json.dumps(dict(profile=profile, qualification=dict(
        fingerprint=fit, measured_stdin_bytes=allowance))))
    (state / "sandbox-profiles.toml").write_text(f"""
[profiles.coding]
openshell = {json.dumps(str(rt.CLI))}
gateway = "{gateway}"
workspace = "default"
driver = "vm"
runtime = {json.dumps(str(runtime))}
image = "{image}"
policy = {json.dumps(str(policy))}
providers = ["strata-test"]
provider_route = {{ provider_type = "fixture-strata-omp", binary = "/usr/local/bin/omp", host = "host.openshell.internal", port = 42372 }}
guest_tool = "omp"
guest_args = ["--model", "strata/qwen4-35b-a3b-gsq-rco-iq3_xxs", "--thinking", "off", "--no-title"]
source = "committed-only"
vm = {{ vcpus = 3, mem_mib = 2560 }}
provision_timeout_secs = 180
guest_env = {{ LANG = "C.UTF-8", TZ = "UTC" }}
""")
    run.cli("provider", "profile", "import", "-f", str(provider_profile))
    run.cli("provider", "create", "--name", "strata-test", "--type", "fixture-strata-omp")

    # ---- Section 8.4: complete workflow under faults (spliced after common setup) ----
    import signal, uuid
    PROVIDER_PORT = 42372
    run_id = uuid.uuid4().hex[:8]
    probes = {}

    def save(name, value):
        probes[name] = value
        (evidence / "faults.json").write_text(json.dumps(probes, indent=2, default=str) + "\n")

    def host_db():
        return sqlite3.connect(f"file:{state / 'hcom.db'}?mode=ro", uri=True)

    COUNT_SQL = ("SELECT COUNT(*) FROM events WHERE type='message' "
                 "AND json_extract(data,'$.text') LIKE ?")

    def host_count(marker):
        with host_db() as db:
            return db.execute(COUNT_SQL, (f"%{marker}%",)).fetchone()[0]

    def controller():
        return host_json("sandbox", "controller", "status")

    def pid_alive(pid):
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False

    # -- relay coexistence: a private local MQTT broker and a full-topic recorder --
    mosq = Path("/nix/store/0wcsi178d3bw01rvg7sl8bm7qjz2srgw-mosquitto-2.1.4/bin")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        mport = sock.getsockname()[1]
    (evidence / "mosquitto.conf").write_text(
        f"listener {mport} 127.0.0.1\nallow_anonymous true\npersistence false\n")
    broker = subprocess.Popen([mosq / "mosquitto", "-c", str(evidence / "mosquitto.conf")],
        stdout=subprocess.DEVNULL, stderr=open(evidence / "mosquitto.log", "wb"))
    time.sleep(1)
    relay_log = open(evidence / "relay-traffic.bin", "wb")
    recorder = subprocess.Popen([mosq / "mosquitto_sub", "-h", "127.0.0.1", "-p", str(mport),
        "-t", "#", "-v"], stdout=relay_log, stderr=subprocess.STDOUT)
    try:
        relay_new = host("relay", "new", "--broker", f"mqtt://127.0.0.1:{mport}", check=False, timeout=60)
        (evidence / "relay-new.log").write_text(relay_new.stdout + relay_new.stderr)
        assert relay_new.returncode == 0, relay_new.stderr[-1500:]
        host("relay", "daemon", "start", check=False, timeout=30)
        token = next(line.split("hcom relay connect ", 1)[1].strip()
                     for line in relay_new.stdout.splitlines() if "hcom relay connect " in line)
        peer_state = Path(tempfile.mkdtemp(prefix="relay-peer-", dir=evidence))
        (peer_state / "home").mkdir()
        peer_env = dict(env, HCOM_DIR=str(peer_state), HOME=str(peer_state / "home"))
        def peer(*args, check=True, timeout=60):
            task = subprocess.run([binary, *args], env=peer_env, text=True, capture_output=True, timeout=timeout)
            if check and task.returncode:
                raise RuntimeError(f"peer hcom {args[:2]} failed: {task.stderr[:800]}")
            return task
        joined = peer("relay", "connect", token, check=False)
        (evidence / "relay-peer-connect.log").write_text(joined.stdout + joined.stderr)
        assert joined.returncode == 0, joined.stderr[-800:]
        peer("relay", "daemon", "start", check=False, timeout=30)
        relay_status = host("relay", check=False, timeout=30)
        (evidence / "relay-status.txt").write_text(relay_status.stdout + relay_status.stderr)
        record("relay-enabled", broker_port=mport)

        host("start", "--name", requester)
        host("start", "--name", "relay-control")
        local_mark = f"LOCAL-RELAY-CONTROL-{run_id}"
        host("send", "@relay-control", "--name", requester, "--", local_mark)

        # -- launching-terminal closure: launch from its own PTY session, then hang it up --
        launch_prompt = (
            "Run exactly once from your checkout using your shell tool: "
            "python3 section83.py no-artifact. This helper sends the final hcom reply for you. "
            "After it exits, stop. Do not send a second final.")
        master, slave = os.openpty()
        launcher = subprocess.Popen([binary, "omp", "--name", requester, "--hcom-sandbox", "coding",
            "--headless", "--dir", str(source), "--hcom-prompt", launch_prompt, "--go", "--json"],
            env=env, stdin=slave, stdout=slave, stderr=slave, start_new_session=True)
        os.close(slave)
        chunks = []
        while True:
            try:
                data = os.read(master, 65536)
            except OSError:
                break
            if not data:
                break
            chunks.append(data)
        launcher.wait(timeout=600)
        output = b"".join(chunks).decode(errors="replace")
        (evidence / "omp-launch.pty").write_text(output)
        assert launcher.returncode == 0, output[-1500:]
        launched = json.loads(next(line for line in output.splitlines() if line.startswith('{"team"')))
        handle, = launched["handles"]
        worker = handle["worker"]
        ctl = controller()
        owner = ctl["owner"]["pid"]
        try:
            os.killpg(launcher.pid, signal.SIGHUP)
        except ProcessLookupError:
            pass
        os.close(master)
        time.sleep(3)
        ctl_after = controller()
        assert ctl_after["alive"] and ctl_after["owner"]["pid"] == owner and pid_alive(owner), ctl_after
        assert os.getsid(owner) != launcher.pid
        record("terminal-closed", worker=worker, sandbox_id=handle["sandbox_id"],
               generation=handle["generation"], controller_pid=owner,
               controller_sid=os.getsid(owner), launch_session=launcher.pid)

        def guest_py(code, timeout=60):
            out = run.cli("sandbox", "exec", "--no-tty", "--no-login-shell",
                handle["sandbox_name"], "--", "python3", "-c", code, timeout=timeout)
            return out.stdout

        GUEST = ("import json, os, sqlite3, subprocess, sys\n"
                 "os.environ['HCOM_DIR']='/sandbox/hcom-run/state'\n"
                 "os.environ.setdefault('HOME','/sandbox')\n"
                 "db=sqlite3.connect('file:/sandbox/hcom-run/state/hcom.db?mode=ro',uri=True)\n"
                 "local=db.execute('SELECT local_name FROM sandbox_guest_directory').fetchone()[0]\n")

        def guest_count(marker):
            return int(guest_py(GUEST + f"print(db.execute({COUNT_SQL!r},('%{marker}%',)).fetchone()[0])").strip())

        guest_requester = json.loads(guest_py(GUEST + "print(json.dumps([r[0] for r in db.execute("
            "\"SELECT name FROM instances\")]))"))
        save("guest_instances", guest_requester)

        def idle():
            sample = host_json("list", worker, "--json")
            if sample["openshell"]["bridge"].get("last_activity") == "listening":
                return sample["openshell"]

        def result_row(thread):
            def check():
                with host_db() as db:
                    row = db.execute("SELECT final_event, outcome FROM sandbox_result_requests "
                        "WHERE thread=? AND requester=?", (thread, requester)).fetchone()
                    return row[0] if row and row[0] is not None else None
            return check

        def wait_args(thread, cursor):
            return ["events", "--wait", "0", "--name", requester, "--thread", thread,
                    "--after-id", cursor, "--result-from", worker]

        thread0 = f"launch-{handle['generation']}"
        until("startup final", result_row(thread0), 240)
        record("startup-completed", request_event=handle["request_event"])
        until("worker idle", idle, 180)

        # -- bridge/router interruption during the artifact workflow --
        cursor = host("events", "--cursor").stdout.strip()
        thread = f"section84-interrupted-{run_id}"
        request = host_json("send", f"@{worker}", "--name", requester, "--thread", thread,
            "--intent", "request", "--result-artifacts", "required", "--json", "--",
            f"[{run_id}] Run exactly once from your checkout using your shell tool: python3 section83.py. "
            "The helper commits the fixture file and sends the final result with its Git descriptor. "
            "After it exits, stop. Do not send another final.")
        os.kill(owner, signal.SIGKILL)
        killed_at = time.monotonic()
        until("controller death observed", lambda: not controller()["alive"], 20)
        # A requester waiting on the result restarts enabled forwarding.
        waiter = subprocess.Popen([binary, "events", "--wait", "600", "--name", requester,
            "--thread", thread, "--after-id", cursor, "--result-from", worker],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        lazy = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            status = controller()
            if status["alive"]:
                lazy = status
                break
            time.sleep(1)
        assert lazy is not None, "waiting on the result did not restart the controller"
        recovered = controller()
        assert recovered["alive"] and recovered["owner"]["pid"] != owner, recovered
        record("controller-interrupted", killed_pid=owner, lazy_restart=lazy is not None,
               new_pid=recovered["owner"]["pid"], seconds=round(time.monotonic() - killed_at, 1))
        owner = recovered["owner"]["pid"]
        final_event = until("interrupted workflow final", result_row(thread), 300)
        pending = host(*wait_args(thread, cursor), check=False)
        (evidence / "interrupted-pending.json").write_text(pending.stdout)
        attempt, = [f for f in state.glob("sandbox-runs/**/attempt.json")
            if json.loads(f.read_text()).get("sandbox_id") == handle["sandbox_id"]]
        base = attempt.parent.parent / "base.bundle"
        artifact = host_json("sandbox", "artifact", "collect", str(final_event), str(base.resolve()))
        report = host_json(*wait_args(thread, cursor))
        assert report["id"] == final_event and report["data"]["reply_to_local"] == request["event_id"], report
        waited, _ = waiter.communicate(timeout=120)
        (evidence / "interrupted-waiter.json").write_text(waited)
        assert waiter.returncode == 0 and json.loads(waited)["id"] == final_event, waited[-800:]
        with host_db() as db:
            finals = db.execute("SELECT COUNT(*) FROM events WHERE type='message' AND "
                "json_extract(data,'$.thread')=? AND json_extract(data,'$.from')=?",
                (thread, worker)).fetchone()[0]
        guest_requests = guest_count(f"[{run_id}] Run exactly once")
        assert guest_requests == 1, guest_requests
        save("interrupted_workflow", dict(request_event=request["event_id"], final_event=final_event,
            worker_messages_in_thread=finals, guest_inbox_copies=guest_requests, artifact=artifact,
            pending=json.loads(pending.stdout or "{}").get("outcome")))
        record("interrupted-workflow-ready", request_event=request["event_id"], final_event=final_event,
               guest_inbox_copies=guest_requests, worker_messages_in_thread=finals)
        (evidence / "interrupted-report.json").write_text(json.dumps(report, indent=2) + "\n")
        if os.environ.get("HCOM_FAULTS_STOP_AFTER_INTERRUPT"):
            raise SystemExit(0)
        until("worker idle after workflow", idle, 180)

        # -- artifact failure: a final whose descriptor does not match its bundle --
        until("worker idle before artifact failure", idle, 180)
        cursor2 = host("events", "--cursor").stdout.strip()
        thread2 = f"section84-artifact-failure-{run_id}"
        hold = ("TEST ONLY: take no action. Do not run any command and do not send any hcom message. "
                "Another process answers this request.")
        req2 = host_json("send", f"@{worker}", "--name", requester, "--thread", thread2, "--intent", "request",
            "--result-artifacts", "required", "--json", "--", hold)
        bad = guest_py(GUEST + (
            "import hashlib, pathlib, time\n"
            "for _ in range(60):\n"
            f"    row=db.execute('SELECT request, requester, request_event FROM sandbox_result_requests WHERE thread=?',({thread2!r},)).fetchone()\n"
            "    if row: break\n    time.sleep(1)\n"
            "request, req, reply=row\n"
            "os.chdir('/sandbox/hcom-run/checkout')\n"
            "head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip()\n"
            "base=subprocess.check_output(['git','rev-list','--max-parents=0','HEAD'],text=True).split()[0]\n"
            "slot=hashlib.sha256(request.encode()).hexdigest()\n"
            "b=pathlib.Path('/sandbox/hcom-artifacts')/f'{slot}.bundle'; b.parent.mkdir(exist_ok=True)\n"
            "b.write_bytes(b'not a git bundle\\n')\n"
            "fake=lambda c: c[:-1]+('0' if c[-1]!='0' else '1')\n"
            "def send(b, text):\n"
            "    desc=json.dumps(dict(base_commit=b,result_commit=fake(b),bytes=17,sha256='0'*64))\n"
            f"    t=subprocess.run(['/usr/local/bin/hcom','send',f'@{{req}}','--name',local,'--thread',{thread2!r},'--reply-to',str(reply),'--result','completed','--result-artifact',desc,'--json','--',text],capture_output=True,text=True)\n"
            "    return [t.returncode,t.stdout[-600:],t.stderr[-600:]]\n"
            "wrong=send(head,'Section 8.4 artifact naming the wrong base')\n"
            "ev=json.loads(wrong[1]).get('event_id') if wrong[0]==0 else None\n"
            "rej=None\n"
            "for _ in range(90):\n"
            "    if ev is None: break\n"
            "    rej=db.execute('SELECT accepted, rejected FROM sandbox_outbox WHERE event_id=?',(ev,)).fetchone()\n"
            "    if rej and rej[1]: break\n"
            "    time.sleep(1)\n"
            "mismatch=send(base,'Section 8.4 deliberately mismatched artifact')\n"
            "print(json.dumps([mismatch[0],mismatch[1],mismatch[2],{'wrong_base':wrong,'wrong_base_outbox':rej,'base':base,'head':head}]))\n"), timeout=240)
        bad = json.loads(bad)
        save("artifact_failure_guest_send", bad)
        wrong = bad[3]
        assert wrong["head"] != wrong["base"] and wrong["wrong_base_outbox"] and wrong["wrong_base_outbox"][1] == 1, wrong
        outcome = None
        if bad[0] == 0:
            try:
                final2 = until("mismatched artifact final", result_row(thread2), 300)
            except RuntimeError:
                diag = guest_py(GUEST + (
                    "cols=[r[1] for r in db.execute('PRAGMA table_info(sandbox_outbox)')]\n"
                    "rows=db.execute('SELECT * FROM sandbox_outbox').fetchall()\n"
                    "out=[{c:(v if not isinstance(v,(bytes,str)) or len(v)<200 else f'<{len(v)}>') for c,v in zip(cols,r)} for r in rows[-8:]]\n"
                    "log=open('/sandbox/hcom-run/state/.tmp/logs/hcom.log',errors='replace').read().splitlines()\n"
                    "print(json.dumps({'outbox':out,'outbox_rows':len(rows),'log':[l[-300:] for l in log if 'sandbox' in l or 'artifact' in l][-30:]},default=str))\n"))
                (evidence / "artifact-failure-guest-diagnostic.json").write_text(diag)
                raise
            collect = host("sandbox", "artifact", "collect", str(final2), str(base.resolve()), check=False)
            report2 = host(*wait_args(thread2, cursor2), check=False)
            outcome = dict(final_event=final2, collect_rc=collect.returncode,
                collect_err=(collect.stderr or collect.stdout)[-800:], wait_rc=report2.returncode,
                wait=report2.stdout[-1500:])
            assert collect.returncode != 0, collect.stdout
            assert '"ready"' not in report2.stdout or report2.returncode != 0, report2.stdout
        host_shape = git_shape(project)
        save("artifact_failure", dict(request_event=req2["event_id"], guest_send=bad, host=outcome,
            host_checkout_unchanged=host_shape == host_before))
        assert host_shape == host_before
        record("artifact-failure-explicit", guest_send_rc=bad[0], host=outcome and outcome["collect_rc"])

        # -- sustained reverse output with a stalled reader and a mid-stream bridge kill --
        rev = f"REV-{run_id}"
        sender = GUEST + (
            "import pathlib\n"
            f"marker={rev!r}\n"
            "ok=[]\n"
            "for i in range(14):\n"
            "    p=pathlib.Path(f'/tmp/rev-{i}.txt'); p.write_text(f'{marker}-{i:02d} '+'r'*(180*1024))\n"
            f"    t=subprocess.run(['/usr/local/bin/hcom','send','@{requester}','--name',local,'--file',str(p)],capture_output=True,text=True)\n"
            "    ok.append([i,t.returncode,t.stderr[-300:]])\n"
            "print(json.dumps(ok))\n")
        stream = subprocess.Popen([rt.CLI, "--gateway-endpoint", run.endpoint, "sandbox", "exec",
            "--no-tty", "--no-login-shell", handle["sandbox_name"], "--", "python3", "-c", sender],
            env=run.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        until("first reverse message", lambda: host_count(rev) >= 1, 120)
        os.kill(owner, signal.SIGSTOP)
        stalled_at = host_count(rev)
        time.sleep(20)
        stalled_end = host_count(rev)
        os.kill(owner, signal.SIGCONT)
        until("reverse output resumes", lambda: host_count(rev) > stalled_end or host_count(rev) >= 14, 120)
        os.kill(owner, signal.SIGKILL)
        killed_mid = host_count(rev)
        time.sleep(3)
        if not controller()["alive"]:
            host("sandbox", "controller", "recover")
        owner = controller()["owner"]["pid"]
        out, err = stream.communicate(timeout=600)
        until("all reverse output", lambda: host_count(rev) >= 14, 420)
        time.sleep(5)
        counts = {i: host_count(f"{rev}-{i:02d} ") for i in range(14)}
        assert all(c == 1 for c in counts.values()), counts
        save("reverse_output", dict(messages=14, bytes_each=180 * 1024, guest_sends=json.loads(out or "[]"),
            stderr=err[-1000:], during_stall=[stalled_at, stalled_end], at_mid_stream_kill=killed_mid,
            host_copies=counts))
        record("reverse-output-exact", messages=14, stall=[stalled_at, stalled_end], killed_at=killed_mid)

        # -- valid-frame flooding with asserted storage bounds --
        FLOOD_N = 450
        MIB = 1024 * 1024
        # Limits::default(): pending 256 msgs / 16 MiB; run 2,000 / 32 MiB;
        # team 8,000 / 128 MiB; host 32,000 / 512 MiB.
        BUDGETS = {"run": (2000, 32 * MIB), "team": (8000, 128 * MIB), "host": (32000, 512 * MIB)}
        flood = f"FLOOD-{run_id}"
        def route_lines():
            log = state / ".tmp/logs/hcom.log"
            return sum('"bridge.route"' in line for line in log.read_text(errors="replace").splitlines())
        route_before = route_lines()
        flooder = GUEST + (
            "import time\nres=[]\nstart=time.monotonic()\npeak=[0,0]\n"
            f"for i in range({FLOOD_N}):\n"
            f"    t=subprocess.run(['/usr/local/bin/hcom','send','@{requester}','--name',local,'--',f'{flood}-{{i:03d}} '],capture_output=True,text=True)\n"
            "    res.append([i,t.returncode,(t.stderr or '')[-160:]])\n"
            "    n,b=db.execute('SELECT COUNT(*), COALESCE(SUM(wire_bytes),0) FROM sandbox_outbox WHERE accepted=0').fetchone()\n"
            "    peak=[max(peak[0],n),max(peak[1],b)]\n"
            "print(json.dumps({'elapsed':time.monotonic()-start,'results':res,'peak_pending':peak}))\n")
        flooded = json.loads(guest_py(flooder, timeout=1200))
        failures = [r for r in flooded["results"] if r[1] != 0]
        accepted_10s = host_count(flood)
        queued = FLOOD_N - len(failures)
        samples, last_progress, start_drain = [], time.monotonic(), time.monotonic()
        while time.monotonic() - start_drain < 900:
            got = host_count(flood)
            if not samples or got != samples[-1][1]:
                last_progress = time.monotonic()
            samples.append([round(time.monotonic() - start_drain, 1), got])
            if got >= queued or time.monotonic() - last_progress > 120:
                break
            time.sleep(5)
        drain_seconds = time.monotonic() - start_drain
        accepted_20s = host_count(flood)
        save("flood_drain", dict(queued=queued, samples=samples))
        with host_db() as db:
            usage = db.execute("SELECT * FROM sandbox_usage").fetchall()
        dupes = [i for i in range(FLOOD_N) if host_count(f"{flood}-{i:03d} ") > 1]
        guest_store = json.loads(guest_py(GUEST + (
            "import os\n"
            "n,b=db.execute('SELECT COUNT(*), COALESCE(SUM(wire_bytes),0) FROM sandbox_outbox WHERE accepted=0').fetchone()\n"
            "files=[p for p in os.listdir('/sandbox/hcom-run/state') if p.startswith('hcom.db')]\n"
            "print(json.dumps({'pending':[n,b],'db_bytes':sum(os.path.getsize('/sandbox/hcom-run/state/'+p) for p in files)}))\n")))
        route_during = route_lines() - route_before
        host_log_bytes = (state / ".tmp/logs/hcom.log").stat().st_size
        bounds = dict(
            guest_peak_pending=flooded["peak_pending"], pending_budget=[256, 16 * MIB],
            explicit_rejections=len([f for f in failures if "pending queue quota exhausted" in f[2]]),
            usage_rows=usage, budgets=BUDGETS, host_db_bytes=(state / "hcom.db").stat().st_size,
            guest_after_drain=guest_store, route_warnings_during_flood=route_during,
            drain_seconds=round(drain_seconds, 1), host_log_bytes=host_log_bytes)
        save("flood", dict(sent=FLOOD_N, guest_elapsed=flooded["elapsed"], guest_failures=len(failures),
            failure_samples=failures[:5], host_accepted_after=accepted_10s, host_accepted_10s_later=accepted_20s,
            usage_rows=usage, db_bytes=(state / "hcom.db").stat().st_size))
        save("storage_bounds", bounds)
        assert not dupes, dupes
        assert accepted_20s == queued, (accepted_20s, queued, samples[-5:])
        # The guest queue never exceeds its pending budget; overflow fails explicitly.
        assert flooded["peak_pending"][0] <= 256 and flooded["peak_pending"][1] <= 16 * MIB, bounds
        assert failures and len(failures) == bounds["explicit_rejections"], failures[:3]
        # Accepted history stays inside every aggregate budget.
        for scope, _key, messages, size in usage:
            assert messages <= BUDGETS[scope][0] and size <= BUDGETS[scope][1], (scope, messages, size)
        # The guest queue drains completely; diagnostics stay proportional to time, not traffic.
        assert guest_store["pending"][0] == 0, guest_store
        assert route_during <= drain_seconds / 10 + 10, (route_during, drain_seconds)
        assert host_log_bytes < 16 * MIB and guest_store["db_bytes"] < 64 * MIB, bounds
        record("flood-bounded", guest_failures=len(failures), host_accepted=accepted_20s,
               peak_pending=flooded["peak_pending"], route_warnings=route_during)

        # -- denied host/network access and host-control attempts --
        marker_file = evidence / f"pwned-{run_id}"
        denied = guest_py(GUEST + (
            "import socket\nres={}\n"
            f"for host,port in [('host.openshell.internal',47831),('host.openshell.internal',{PROVIDER_PORT}),('1.1.1.1',443),('10.255.255.254',53)]:\n"
            "    s=socket.socket(); s.settimeout(6)\n"
            "    try:\n        s.connect((host,port)); res[f'{host}:{port}']='connected'\n"
            "    except Exception as e:\n        res[f'{host}:{port}']=type(e).__name__+': '+str(e)[:120]\n"
            "    finally:\n        s.close()\n"
            f"res['host_home']=os.path.exists({str(Path.home())!r})\n"
            f"cmd=subprocess.run(['/usr/local/bin/hcom','send','@{requester}','--name',local,'--',"
            f"'CTRL-{run_id} $(touch {marker_file}) `touch {marker_file}` \\x1b[31mred\\x1b[0m'],capture_output=True,text=True)\n"
            "res['control_text']=[cmd.returncode,cmd.stdout[-300:],cmd.stderr[-300:]]\n"
            f"k=subprocess.run(['/usr/local/bin/hcom','kill','{requester}','--name',local],capture_output=True,text=True)\n"
            "res['guest_kill_host_requester']=[k.returncode,k.stdout[-300:],k.stderr[-300:]]\n"
            "print(json.dumps(res))\n"))
        denied = json.loads(denied)
        until("control text delivered", lambda: host_count(f"CTRL-{run_id}") == 1, 120)
        with host_db() as db:
            ctrl_text = db.execute("SELECT json_extract(data,'$.text') FROM events WHERE type='message' "
                "AND json_extract(data,'$.text') LIKE ?", (f"%CTRL-{run_id}%",)).fetchone()[0]
        requester_row = host_json("list", requester, "--json")
        assert not marker_file.exists()
        assert "\x1b" not in ctrl_text
        assert all(not str(v).startswith("connected") for k, v in denied.items() if ":" in k), denied
        assert denied["host_home"] is False
        assert requester_row.get("name") == requester
        denied.update(host_text=ctrl_text, marker_created=marker_file.exists(),
                      host_requester_status=requester_row.get("status"))
        save("denied_access", denied)
        record("denied-access", probes={k: v for k, v in denied.items() if ":" in k})

        # -- host-to-guest input rotation while the worker is alive --
        with host_db() as db:
            epochs_before = db.execute("SELECT * FROM sandbox_bridge_epochs").fetchall()
        inbound = f"IN-{run_id}"
        sent_in = []
        for i in range(14):
            p = evidence / f"in-{i}.txt"
            p.write_text(f"{inbound}-{i:02d} " + "h" * (180 * 1024))
            sent = host("send", f"@{worker}", "--name", requester, "--file", str(p), "--json", check=False)
            sent_in.append([i, sent.returncode, (sent.stderr or "")[-300:]])
            p.unlink()
        accepted = [s for s in sent_in if s[1] == 0]
        save("input_rotation_sends", sent_in)
        assert len(accepted) == 14, sent_in
        def all_in():
            return guest_count(inbound) >= len(accepted)
        until("guest inbox receives input", all_in, 420)
        guest_copies = {i: guest_count(f"{inbound}-{i:02d} ") for i, rc, _ in accepted}
        assert all(c == 1 for c in guest_copies.values()), guest_copies
        with host_db() as db:
            epochs_after = db.execute("SELECT * FROM sandbox_bridge_epochs").fetchall()
        save("input_rotation", dict(sent=sent_in, guest_copies=guest_copies,
            epochs_before=epochs_before, epochs_after=epochs_after))
        record("input-rotation-exact", accepted=len(accepted), epochs_after=len(epochs_after))

        # -- worker termination before its result --
        try:
            until("worker idle before termination", idle, 120)
            idle_before_kill = True
        except RuntimeError:
            idle_before_kill = False
        save("termination_idle_before_kill", idle_before_kill)
        cursor3 = host("events", "--cursor").stdout.strip()
        thread3 = f"section84-terminated-{run_id}"
        req3 = host_json("send", f"@{worker}", "--name", requester, "--thread", thread3, "--intent", "request",
            "--json", "--", hold)
        time.sleep(5)
        killed = guest_py(GUEST + (
            "import signal\nkilled=[]\nseen=[]\n"
            "for d in os.listdir('/proc'):\n"
            "    if not d.isdigit(): continue\n"
            "    try: argv=open(f'/proc/{d}/cmdline','rb').read().split(b'\\0')\n"
            "    except OSError: continue\n"
            "    first=argv[0].decode(errors='replace')\n"
            "    seen.append([int(d), ' '.join(a.decode(errors='replace') for a in argv)[:120]])\n"
            "    if os.path.basename(first)=='omp':\n"
            "        try:\n            os.kill(int(d), signal.SIGKILL); killed.append([int(d), first])\n"
            "        except OSError as e:\n            killed.append([int(d), first, str(e)])\n"
            "print(json.dumps({'killed':killed,'seen':seen}))\n"))
        killed = json.loads(killed)
        save("termination_processes", killed)
        killed = killed["killed"]
        assert killed and all(len(k) == 2 for k in killed), killed
        def stopped():
            sample = host_json("list", worker, "--json")
            return sample if sample.get("status") not in ("active", "listening") else None
        after_kill = until("worker termination observed", stopped, 180)
        def missing():
            out = host(*wait_args(thread3, cursor3), check=False)
            return out if '"missing_result"' in out.stdout else None
        report3 = until("missing_result without an operator stop", missing, 300)
        with host_db() as db:
            row3 = db.execute("SELECT final_event, outcome FROM sandbox_result_requests WHERE thread=?",
                              (thread3,)).fetchone()
        assert row3 is not None and row3[0] is None, row3
        late_mark = f"LATE-{run_id}"
        late = host_json("send", f"@{worker}", "--name", requester, "--json", "--", late_mark)
        def late_receipt():
            receipt = host_json("sandbox", "receipt", str(late["event_id"]))
            return receipt if receipt["routes"][0]["transport"] == "accepted" else None
        late_receipt = until("mail to an exited worker is accepted", late_receipt, 240)
        save("mail_after_exit", late_receipt)
        assert late_receipt["routes"][0]["agent_delivery"] != "observed", late_receipt
        save("worker_termination", dict(request_event=req3["event_id"], killed=killed,
            status=after_kill.get("status"), status_context=after_kill.get("status_context"),
            openshell=after_kill.get("openshell"), wait_rc=report3.returncode, wait=report3.stdout[-1500:],
            wait_err=report3.stderr[-800:], ledger=row3))
        stop = host("sandbox", "stop", worker, check=False, timeout=240)
        report3b = host(*wait_args(thread3, cursor3), check=False)
        save("worker_termination_after_stop", dict(stop_rc=stop.returncode, stop=stop.stdout[-800:],
            stop_err=stop.stderr[-800:], wait_rc=report3b.returncode, wait=report3b.stdout[-1500:]))
        assert '"missing_result"' in report3b.stdout, report3b.stdout
        record("worker-termination-unresolved", request_event=req3["event_id"], ledger=row3,
               before_stop=json.loads(report3.stdout or "{}").get("outcome"),
               after_stop=json.loads(report3b.stdout).get("outcome"))

        # -- relay coexistence: local traffic replicates, sandbox traffic does not --
        def peer_count(text):
            with sqlite3.connect(f"file:{peer_state / 'hcom.db'}?mode=ro", uri=True) as db:
                return db.execute("SELECT COUNT(*) FROM events WHERE data LIKE ?", (f"%{text}%",)).fetchone()[0]
        try:
            until("relay peer imports local control traffic", lambda: peer_count(local_mark) > 0, 120)
            peer_control = True
        except RuntimeError:
            peer_control = False
        peer_leaks = {m: peer_count(m) for m in (rev, flood, inbound, f"CTRL-{run_id}", run_id + "] Run",
                                                 worker, handle["sandbox_name"], handle["generation"])}
        with sqlite3.connect(f"file:{peer_state / 'hcom.db'}?mode=ro", uri=True) as db:
            peer_events = db.execute("SELECT type, COUNT(*) FROM events GROUP BY type").fetchall()
            peer_instances = [r[0] for r in db.execute("SELECT name FROM instances")]
        save("relay_peer", dict(local_control_imported=peer_control, sandbox_markers=peer_leaks,
                                event_types=peer_events, instances=peer_instances))
        assert peer_control, "relay peer never imported the local control message"
        assert not any(peer_leaks.values()), peer_leaks
        assert worker not in peer_instances, peer_instances
        relay_log.flush()
        traffic = (evidence / "relay-traffic.bin").read_bytes()
        leaked = {m: m.encode() in traffic for m in (rev, flood, inbound, f"CTRL-{run_id}", run_id + "] Run",
                                                     worker, handle["sandbox_name"])}
        control_seen = local_mark.encode() in traffic
        topics = sorted({line.split(b" ", 1)[0].decode(errors="replace")
                         for line in traffic.splitlines() if line})[:40]
        save("relay", dict(bytes=len(traffic), topics=topics, local_control_replicated=control_seen,
                           sandbox_markers_seen=leaked))
        record("relay-isolated", bytes=len(traffic), peer_control=peer_control,
               peer_instances=peer_instances)
        host_after = git_shape(project)
        seed_after = git_shape(source)
        assert host_before == host_after and seed_before == seed_after
        (evidence / "preservation.json").write_text(json.dumps({
            "host": {"before": host_before, "after": host_after},
            "fixture": {"before": seed_before, "after": seed_after}}, indent=2) + "\n")
        route_log = []
        for line in (state / ".tmp/logs/hcom.log").read_text(errors="replace").splitlines():
            if '"bridge.route"' in line:
                entry = json.loads(line)
                route_log.append([entry.get("ts"), entry.get("msg", "")[-120:]])
        save("route_backoff_log", route_log)
        record("faults-complete", db_bytes=(state / "hcom.db").stat().st_size)
    finally:
        host("relay", "off", check=False, timeout=30)
        host("relay", "daemon", "stop", check=False, timeout=30)
        try:
            peer("relay", "daemon", "stop", check=False, timeout=30)
        except NameError:
            pass
        recorder.terminate()
        broker.terminate()
        relay_log.close()
finally:
    try:
        if run.proc is not None and run.proc.poll() is None:
            rows = json.loads(run.cli("sandbox", "list", "-o", "json", timeout=10).stdout)["sandboxes"]
            for row in rows:
                if row["name"].startswith("hcom-") and 'workflow-ready' not in {rec['stage'] for rec in records}:
                    try:
                        main = "import pathlib; paths=list(pathlib.Path('/sandbox/.omp/log').glob('*.log')); print([(str(p),p.stat().st_size) for p in paths]); print('\\n'.join(line for path in paths for line in path.read_text(errors='replace').splitlines()[-75:] if any(check in line.lower() for check in ('warn','error','failed','reconnect','http status')))[-7500:])"
                        diagnostic = run.cli("sandbox", "exec", "--no-tty", "--no-login-shell",
                            row["name"], "--", "python3", "-c", main, timeout=12)
                        (evidence / "guest-diagnostic.log").write_text(diagnostic.stdout[-8000:])
                    except Exception as exc:
                        (evidence / "guest-diagnostic.log").write_text(str(exc)[:800])
                delete_exact(row["name"], row["id"])
    finally:
        try:
            host("sandbox", "controller", "stop", check=False, timeout=20)
        finally:
            run.stop_gateway()
            private.cleanup()
