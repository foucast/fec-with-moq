"""One burst-loss scenario through a local moqx relay, for one coder (T9 part B).

    python scripts/run_netem_scenario.py run --coder swif --loss 2 --burst 3 --blocks 300 --out results/netem
    python scripts/run_netem_scenario.py run --coder isal --loss 0 --blocks 100 --out results/netem   # control
    python scripts/run_netem_scenario.py summary results/netem

What it does, per run: starts a stock moqx container on 127.0.0.1 (GSO off unless --gso), starts
the Python publisher (source and repair as datagrams) and ONE Python subscriber (--take 1 or 3
rungs) as separate processes. One only: netem drops consecutive packets of the relay's egress,
so with two subscribers a burst is shared between them and each sees shorter bursts than asked. opens the gate once both are subscribed, applies netem on the
relay's egress with scripts/netem_burst.sh (Gilbert-Elliott, mean burst = --burst packets),
and when the run ends measures from the subscribers' own arrival records the loss and the
burst length that really happened. No root on the host: docker only. Public relays are never
used.

A run whose observed mean loss is further than 0.5 percentage point from --loss, or whose
observed mean burst is further than 20 % from --burst, is marked "off target" in its json: it
is not a result. Observed bursts are runs of consecutive missing source symbols inside a block
(a burst that straddles two blocks is cut in two).
"""
import argparse
import glob
import json
import os
import pickle
import re
import statistics
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, HERE)

IMAGE = "ghcr.io/openmoq/moqx:latest"
DEADLINE = 0.5
DEFAULTS = dict(MOQX_THREADS=4, MOQX_LOCAL_FWD="true", MOQX_SEND_PKTS=16, MOQX_RECV_PKTS=256,
                MOQX_UDP_BUFFER=1048576, MOQX_IGNORE_PATH_MTU="false", MOQX_BATCH_WRITES="false",
                MOQX_BBR_SKIP_PROBE_RTT="false", MOQX_MOQT_VERSIONS="[16, 18, 22]",
                MOQX_BIND_ADDR="0.0.0.0", MOQX_PORT=4433, MOQX_CERT="/certs/cert.pem",
                MOQX_KEY="/certs/key.pem", MOQX_INSECURE="false", MOQX_CC="bbr2",
                MOQX_CACHE="true", MOQX_MAX_TRACKS=1000, MOQX_MAX_GROUPS=100,
                MOQX_ADMIN_PORT=8000, MOQX_QLOG_DIR="/var/log/moqx/qlog", MOQX_QLOG_SAMPLE=0,
                MOQX_PICO_LISTENER="")


def sh(*cmd, check=True, **kw):
    return subprocess.run(cmd, check=check, capture_output=True, text=True, **kw)


def render_config(gso: bool) -> str:
    """The image's config template with its defaults filled in, and GSO as asked."""
    tpl = sh("docker", "run", "--rm", "--entrypoint", "cat", IMAGE,
             "/usr/local/share/moqx/config.docker.yaml").stdout
    text = re.sub(r"\$\{(MOQX_\w+)\}", lambda m: str(DEFAULTS[m.group(1)]), tpl)
    return text.replace("enable_gso: true", f"enable_gso: {'true' if gso else 'false'}")


def make_certs(d: str) -> None:
    os.makedirs(d, exist_ok=True)
    if os.path.exists(f"{d}/cert.pem"):
        return
    sh("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
       "-days", "10", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
       "-keyout", f"{d}/key.pem", "-out", f"{d}/cert.pem")
    os.chmod(f"{d}/key.pem", 0o644)


def observed(raw: str, deadline_json: str) -> dict:
    """Loss and bursts that really happened, from one subscriber's arrivals."""
    import relay_fec as rf
    from fecmoq.moq import make_block, rung_slices  # noqa: F401
    from fecmoq.symbols import SPAN, layout_block
    with open(raw, "rb") as f:
        d = pickle.load(f)
    meta, recs = d["meta"], d["recs"]
    rf.annotate(meta, recs)
    blocks = rf.block_view(recs)
    exp = miss = runs = 0
    bursts: list[int] = []
    for b in rf.measured(meta):
        truth = make_block(meta["seed"], b, meta["objects"], meta.get("gop", 0))
        k = layout_block([len(o) for o in truth], SPAN).k
        have = blocks.get(b, {"src": {}})["src"]
        run = 0
        for i in range(k):
            if i in have:
                if run:
                    bursts.append(run)
                run = 0
            else:
                run += 1
        if run:
            bursts.append(run)
        exp += k
        miss += k - sum(1 for i in range(k) if i in have)
    with open(deadline_json) as f:
        res = json.load(f)
    at = res["at"][str(DEADLINE)]
    rep_exp, rep_got = res["path_loss"]["repair_expected"], res["path_loss"]["repair_received"]
    return dict(src_expected=exp, src_missing=miss, loss_pct=100 * miss / exp if exp else None,
                bursts=len(bursts), mean_burst=statistics.mean(bursts) if bursts else 0.0,
                max_burst=max(bursts, default=0),
                repair_loss_pct=100 * (1 - sum(rep_got) / sum(rep_exp)) if sum(rep_exp) else None,
                blocks=res["meta"]["blocks"],
                recovered={k: v["recovered"] for k, v in at.items()},
                late={k: dict(late=v["src_late"], never=v["src_never"]) for k, v in at.items()})


def run_one(a, rep: int) -> dict:
    tag = f"{a.coder}-L{a.loss:g}-B{a.burst:g}-t{a.take}-r{rep}"
    out = os.path.join(a.out, tag)
    os.makedirs(out, exist_ok=True)
    certs = os.path.join(a.out, "certs")
    make_certs(certs)
    cfg = os.path.join(out, "moqx.yaml")
    with open(cfg, "w") as f:
        f.write(render_config(a.gso))
    name = f"moqx-t9-{os.getpid()}-{rep}"
    ns = f"t9-{os.getpid()}-{rep}-{int(time.time()) % 100000}"
    gate = os.path.join(out, "gate")
    if os.path.exists(gate):
        os.remove(gate)
    relay = f"moqt://127.0.0.1:{a.port}/moq-relay"
    common = ["--relay", relay, "--insecure", "--ns", ns, "--blocks", str(a.blocks),
              "--objects", "12", "--rungs", "0.15,0.15,0.15", "--out", out]
    env = dict(os.environ, FECMOQ_CODER=a.coder)
    procs: list[subprocess.Popen] = []
    summary = dict(tag=tag, coder=a.coder, loss=a.loss, burst=a.burst, take=a.take, rep=rep, gso=a.gso)
    sh("docker", "run", "-d", "--rm", "--name", name, "-p", f"127.0.0.1:{a.port}:4433/udp",
       "-v", f"{certs}:/certs:ro", "-v", f"{cfg}:/etc/moqx/config.yaml:ro", IMAGE)
    try:
        for _ in range(40):
            if "listening" in sh("docker", "logs", name, check=False).stderr + \
                    sh("docker", "logs", name, check=False).stdout:
                break
            time.sleep(0.5)
        pub = subprocess.Popen([sys.executable, "scripts/relay_fec.py", "pub", *common, "--gate-file", gate,
                                "--source-mapping", "datagram", "--repair-mapping", "datagram"],
                               cwd=ROOT, env=env, stdout=open(f"{out}/pub.log", "w"), stderr=subprocess.STDOUT)
        procs.append(pub)
        time.sleep(3)
        dur = a.blocks * 0.2 + 12
        subs = {}
        for take in (a.take,):
            subs[take] = subprocess.Popen(
                [sys.executable, "scripts/relay_fec.py", "sub", *common, "--take", str(take), "--label", f"s{take}",
                 "--duration", str(dur), "--deadlines", str(DEADLINE)],
                cwd=ROOT, env=env, stdout=open(f"{out}/s{take}.log", "w"), stderr=subprocess.STDOUT)
            procs.append(subs[take])
        t0 = time.time()
        while time.time() - t0 < 30:
            if all("SUBSCRIBED" in open(f"{out}/s{t}.log").read() for t in subs):
                break
            time.sleep(0.5)
        else:
            raise RuntimeError(f"{tag}: subscribers did not subscribe in 30 s")
        if a.loss > 0:
            nenv = dict(os.environ, NETEM_SEED=str(1000 + rep))
            sh(os.path.join(HERE, "netem_burst.sh"), "up", name, str(a.loss), str(a.burst), env=nenv)
        open(gate, "w").close()
        for p in subs.values():
            p.wait(timeout=dur + 60)
        pub.wait(timeout=60)
        if a.loss > 0:
            summary["tc_stats"] = sh(os.path.join(HERE, "netem_burst.sh"), "stats", name).stdout.strip()
    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
        if a.loss > 0:
            subprocess.run([os.path.join(HERE, "netem_burst.sh"), "down", name], capture_output=True)
        sh("docker", "rm", "-f", name, check=False)

    enc = re.search(r"encode on the critical path p50 ([\d.]+) ms max ([\d.]+) ms", open(f"{out}/pub.log").read())
    summary["encode_critical_path_ms"] = dict(p50=float(enc[1]), max=float(enc[2])) if enc else None
    o = observed(f"{out}/s{a.take}.arrivals.pkl", f"{out}/s{a.take}.result.json")
    o["off_target"] = bool(a.loss > 0 and (abs(o["loss_pct"] - a.loss) > 0.5 or
                                            abs(o["mean_burst"] - a.burst) > 0.2 * a.burst))
    summary["obs"] = o
    with open(f"{out}/summary.json", "w") as f:
        json.dump(summary, f, indent=1)
    return summary


def do_summary(d: str) -> None:
    rows = [json.load(open(p)) for p in sorted(glob.glob(os.path.join(d, "*", "summary.json")))]
    groups: dict = {}
    for r in rows:
        groups.setdefault((r["loss"], r["burst"], r["take"], r["coder"]), []).append(r)
    print("| loss % | mean burst | rungs | coder | runs | observed loss % | observed mean burst | "
          "off target | blocks recovered | source only | encode p50 / max ms |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    for (loss, burst, take, coder), rs in sorted(groups.items()):
        n = sum(x["obs"]["blocks"] for x in rs)
        rec = sum(x["obs"]["recovered"][str(take)] for x in rs)
        src = sum(x["obs"]["recovered"]["0"] for x in rs)
        ol = statistics.mean(x["obs"]["loss_pct"] for x in rs)
        ob = statistics.mean(x["obs"]["mean_burst"] for x in rs)
        off = sum(x["obs"]["off_target"] for x in rs)
        enc = [x["encode_critical_path_ms"] for x in rs if x["encode_critical_path_ms"]]
        e = f"{statistics.mean(x['p50'] for x in enc):.0f} / {max(x['max'] for x in enc):.0f}" if enc else "-"
        print(f"| {loss:g} | {burst:g} | {take} | {coder} | {len(rs)} | {ol:.2f} | {ob:.2f} | {off}/{len(rs)} | "
              f"{rec}/{n} ({100*rec/n:.1f} %) | {src}/{n} ({100*src/n:.1f} %) | {e} |")


def main() -> int:
    ap = argparse.ArgumentParser()
    sp = ap.add_subparsers(dest="cmd", required=True)
    r = sp.add_parser("run")
    r.add_argument("--coder", choices=["isal", "swif"], required=True)
    r.add_argument("--loss", type=float, required=True, help="mean loss percent, 0 = no netem (control)")
    r.add_argument("--burst", type=float, default=2.0, help="mean burst length in packets")
    r.add_argument("--take", type=int, choices=[1, 3], default=3, help="rungs the subscriber takes")
    r.add_argument("--blocks", type=int, default=300)
    r.add_argument("--reps", type=int, default=3)
    r.add_argument("--port", type=int, default=4473)
    r.add_argument("--gso", action="store_true", help="leave moqx's UDP GSO on (bursts then get longer)")
    r.add_argument("--out", required=True)
    s = sp.add_parser("summary")
    s.add_argument("dir")
    a = ap.parse_args()
    if a.cmd == "run":
        a.out = os.path.abspath(a.out)       # docker bind mounts need absolute paths
    if a.cmd == "summary":
        do_summary(a.dir)
        return 0
    for rep in range(a.reps):
        s = run_one(a, rep)
        o = s["obs"]
        print(f"{s['tag']}: observed loss {o['loss_pct']:.2f} % burst {o['mean_burst']:.2f} "
              f"(max {o['max_burst']})  recovered {o['recovered'][str(a.take)]}/{o['blocks']}  "
              f"source only {o['recovered']['0']}{'  OFF TARGET' if o['off_target'] else ''}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
