#!/usr/bin/env python3
"""Static checks for the experimental V2 Brain/Worker deployment assets.

Stdlib only (Python 3.11+ for tomllib). This script does NOT build images,
start containers, contact a daemon, or touch systemd. It verifies the checked-in
Dockerfiles, per-Dockerfile ignore files, Compose files, env examples, systemd
units, README safety statements, and cross-checks env names / binary names
against the v2-node and worker-v2 sources.

Usage: python scripts/verify_v2_deploy_assets.py
"""
from __future__ import annotations

import fnmatch
import json
import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PASSED = 0
FAILURES = []


def check(cond, name, detail=""):
    global PASSED
    if cond:
        PASSED += 1
        print(f"PASS  {name}")
    else:
        FAILURES.append((name, detail))
        print(f"FAIL  {name}" + (f" :: {detail}" if detail else ""))
    return bool(cond)


def read(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# Dockerfile parsing / checks
# ---------------------------------------------------------------------------
def dockerfile_instructions(text):
    """Join Dockerfile line continuations, drop comments/blank lines."""
    out, buf = [], None
    for raw in text.splitlines():
        stripped = raw.strip()
        if buf is None and (not stripped or stripped.startswith("#")):
            continue
        buf = stripped if buf is None else buf + " " + stripped
        if buf.endswith("\\"):
            buf = buf[:-1].rstrip()
            continue
        out.append(buf)
        buf = None
    if buf is not None:
        out.append(buf)
    return out


def parse_dockerfile(text):
    global_args, stages = {}, []
    for line in dockerfile_instructions(text):
        parts = line.split(None, 1)
        kw = parts[0].upper()
        rest = parts[1] if len(parts) > 1 else ""
        if kw == "ARG" and not stages:
            name, _, value = rest.partition("=")
            global_args[name] = value
        if kw == "FROM":
            m = re.match(r"(\S+)(?:\s+AS\s+(\S+))?$", rest, re.I)
            if not m:
                raise ValueError(f"bad FROM: {rest!r}")
            stages.append({"image": m.group(1), "as": m.group(2) or "", "instr": []})
        elif stages:
            stages[-1]["instr"].append((kw, rest))
    return global_args, stages


def resolve_arg(value, args):
    return re.sub(r"\$\{([A-Z0-9_]+)\}", lambda m: args.get(m.group(1), m.group(0)), value)


WORKSPACE_MEMBERS = tomllib.loads(read("Cargo.toml"))["workspace"]["members"]
IGNORE_ALLOW = [
    "Cargo.toml", "Cargo.lock", "rust-toolchain.toml",
    # Cargo.lock is workspace-wide, so --locked needs every member manifest.
    *[f"{member}/Cargo.toml" for member in WORKSPACE_MEMBERS],
    "crates/worker-v2/build.rs",
    "crates/worker-v2/proto/worker_v2.proto", "crates/worker-v2/src/lib.rs",
    "crates/worker-v2/src/process_supervisor/linux_cgroup.rs",
    "crates/v2-node/src/lib.rs",
    "crates/v2-node/src/bin/personal-agent-v2-brain.rs",
    "crates/v2-node/src/bin/personal-agent-v2-worker.rs",
]
IGNORE_EXCLUDE = [
    ".git/config", "target/debug/x", "web/src/App.tsx", "docs/V2_STATUS.md",
    "deploy/v2/README.md", "Dockerfile", "README.md",
    "crates/worker-v2/tests/node.rs", "crates/worker-v2/README.md",
    "crates/v2-node/README.md", "crates/worker-v2/tests/x.rs",
    "crates/worker-v2/.gitignore",
]


def ignore_decision(patterns, path):
    """Best-effort dockerignore matcher for the simple allowlist we ship."""
    allowed = True
    for original in patterns:
        negated = original.startswith("!")
        pat = original[1:] if negated else original
        if pat.endswith("/"):
            if negated:
                pat = pat.rstrip("/")  # un-ignore the directory entry only
            else:
                pat = pat.rstrip("/") + "/**"
        if fnmatch.fnmatchcase(path, pat):
            allowed = negated
    return allowed


def ignore_patterns(rel):
    return [ln.strip() for ln in read(rel).splitlines() if ln.strip() and not ln.lstrip().startswith("#")]


def check_dockerfile(role, other_role, uid, gid, workdir):
    path = f"Dockerfile.v2.{role}"
    text = read(path)
    comment_free = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))
    args, stages = parse_dockerfile(text)
    print(f"\n== {path} ==")
    check(text.splitlines()[0] == "# syntax=docker/dockerfile:1", f"{role}: BuildKit syntax directive first");
    check(any(st["image"] == "${RUST_IMAGE}" for st in stages), f"{role}: builder uses the RUST_IMAGE arg");
    check(args.get("RUST_IMAGE") == "rust:1-bookworm", f"{role}: Rust base image is official floating rust:1-bookworm (same as root Dockerfile; not digest-pinned)", args.get("RUST_IMAGE", ""));
    check("ARG RUST_IMAGE=rust:1-bookworm" in read("Dockerfile"), "root Dockerfile uses the same official rust:1-bookworm tag");
    check(args.get("RUNTIME_IMAGE") == "debian:bookworm-slim", f"{role}: runtime base is debian:bookworm-slim", args.get("RUNTIME_IMAGE", ""));
    check(len(stages) >= 2 and stages[0]["as"] == "builder", f"{role}: multi-stage build with builder stage");
    check(stages[-1]["image"] == "${RUNTIME_IMAGE}", f"{role}: final stage is the minimal runtime, not builder");
    builder, runtime = stages[0], stages[-1]
    b_instr, r_instr = builder["instr"], runtime["instr"]
    b_runs = "\n".join(rest for kw, rest in b_instr if kw == "RUN")
    r_runs = "\n".join(rest for kw, rest in r_instr if kw == "RUN")
    check("apt-get install -y --no-install-recommends protobuf-compiler" in b_runs, f"{role}: builder installs only protoc for tonic-build");
    check("apt-get install -y --no-install-recommends ca-certificates tini" in r_runs, f"{role}: runtime installs ca-certificates and tini only");
    for word in ("chromium", "chrome", "playwright", "puppeteer", "google-chrome"):
        check(word not in comment_free.lower(), f"{role}: no {word} anywhere in Dockerfile");
    check(other_role not in text, f"{role}: other role's binary name never appears in Dockerfile");
    check(f"--bin personal-agent-v2-{role}" in b_runs, f"{role}: builds only --bin personal-agent-v2-{role}");
    check("--bins" not in b_runs, f"{role}: does not build all workspace binaries");
    check("--release --locked -p personal-agent-v2-node" in b_runs, f"{role}: release build is locked to personal-agent-v2-node");
    check("--mount=type=cache,target=/usr/local/cargo/registry" in b_runs and "--mount=type=cache,target=/src/target" in b_runs, f"{role}: Cargo registry/target cache mounts present");
    # COPY sources in builder: manifests + workspace crates only, no COPY ., web, docs, deploy.
    builder_copy_sources = []
    for kw, rest in b_instr:
        if kw != "COPY":
            continue
        rest = re.sub(r"--from=\S+\s*", "", rest)
        tokens = rest.split()
        builder_copy_sources.extend(tokens[:-1])
    allowed_sources = {"Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "crates"}
    check(set(builder_copy_sources) == allowed_sources, f"{role}: builder COPY sources are manifests + workspace crates only", str(builder_copy_sources));
    check("COPY Cargo.toml Cargo.lock rust-toolchain.toml ./" in text, f"{role}: workspace manifests copied explicitly");
    check("RUN rm -f rust-toolchain.toml" in text and "rm -f rust-toolchain.toml" in b_runs, f"{role}: builder drops floating stable rust-toolchain.toml so pinned image toolchain is used");
    check("COPY crates ./crates" in text, f"{role}: workspace crate sources copied explicitly (required by workspace-wide Cargo.lock with --locked)");
    check("Cargo.toml.v2" not in text and "RUN awk" not in text, f"{role}: builder does not rewrite the checked-in workspace manifest");
    check("COPY . " not in text and "COPY ./ " not in text, f"{role}: never copies the entire repository context");
    # Final stage copies exactly one artifact from the builder's /out directory.
    runtime_copies = [(kw, rest) for kw, rest in r_instr if kw == "COPY"]
    expected_src = f"/out/personal-agent-v2-{role}"
    expected_dst = f"/usr/local/bin/personal-agent-v2-{role}"
    check(len(runtime_copies) == 1, f"{role}: final stage has exactly one COPY", str(runtime_copies));
    if len(runtime_copies) == 1:
        check(runtime_copies[0][1] == f"--from=builder {expected_src} {expected_dst}", f"{role}: final COPY installs only {expected_dst} from builder", runtime_copies[0][1]);
    check(runtime["instr"] and any(kw == "USER" and rest == f"${{PA_V2_{role.upper()}_UID}}:${{PA_V2_{role.upper()}_GID}}" for kw, rest in r_instr), f"{role}: USER uses fixed UID:GID args");
    uid_match = [rest for kw, rest in r_instr if kw == "ARG" and rest.startswith(f"PA_V2_{role.upper()}_UID=")]
    gid_match = [rest for kw, rest in r_instr if kw == "ARG" and rest.startswith(f"PA_V2_{role.upper()}_GID=")]
    check(uid_match == [f"PA_V2_{role.upper()}_UID={uid}"] and gid_match == [f"PA_V2_{role.upper()}_GID={gid}"], f"{role}: UID/GID pinned to {uid}:{gid}", f"{uid_match} {gid_match}");
    check(f"--uid \"${{PA_V2_{role.upper()}_UID}}\"" in r_runs and f"--gid \"${{PA_V2_{role.upper()}_GID}}\"" in r_runs, f"{role}: system user created with the pinned UID/GID and --no-create-home");
    check("--no-create-home" in r_runs and "/usr/sbin/nologin" in r_runs, f"{role}: runtime account has no home and nologin shell");
    check(f"WORKDIR {workdir}" in "\n".join(f"{kw} {rest}" for kw, rest in r_instr), f"{role}: runtime WORKDIR is {workdir}");
    check("STOPSIGNAL SIGINT" in "\n".join(f"{kw} {rest}" for kw, rest in r_instr), f"{role}: STOPSIGNAL SIGINT so docker stop reaches the graceful handler");
    ep = [rest for kw, rest in r_instr if kw == "ENTRYPOINT"]
    expected_ep = ["/usr/bin/tini", "-g", "--", expected_dst]
    ok_ep = False
    if len(ep) == 1:
        try:
            ok_ep = json.loads(ep[0]) == expected_ep
        except json.JSONDecodeError:
            ok_ep = False
    check(ok_ep, f"{role}: exec-form tini entrypoint for exactly {expected_dst}", str(ep));
    check(not any(kw in ("CMD", "SHELL") for kw, _ in r_instr), f"{role}: no shell-form CMD/SHELL wrapper in final stage");
    check("cargo" not in r_runs.lower() and "rustup" not in r_runs.lower(), f"{role}: runtime stage installs no Rust toolchain");
    check("useradd" in r_runs and "groupadd" in r_runs, f"{role}: runtime creates its own non-root identity");
    expected_workdir = "/data" if role == "brain" else "/workspace"
    check(workdir == expected_workdir, f"{role}: writable WORKDIR expectation", workdir);
    if role == "brain":
        check(f"install -d -o \"${{PA_V2_BRAIN_UID}}\" -g \"${{PA_V2_BRAIN_GID}}\" -m 0700 /data" in r_runs, "brain: /data created owned by Brain UID/GID mode 0700");
        check("EXPOSE 50071" in "\n".join(f"{kw} {rest}" for kw, rest in r_instr), "brain: EXPOSE 50071");
    else:
        check(f"install -d -o \"${{PA_V2_WORKER_UID}}\" -g \"${{PA_V2_WORKER_GID}}\" -m 0700 /workspace" in r_runs, "worker: /workspace created owned by Worker UID/GID mode 0700");
        check("50071" not in comment_free, "worker: exposes no Brain port/listener in Dockerfile");
    # Per-Dockerfile ignore file.
    ign = f"Dockerfile.v2.{role}.dockerignore"
    check((ROOT / ign).is_file(), f"{role}: per-Dockerfile ignore file {ign} exists");
    pats = ignore_patterns(ign)
    check(pats and pats[0] == "*", f"{role}: ignore file starts with allowlist-style '*'", str(pats[:3]));
    for p in IGNORE_ALLOW:
        check(ignore_decision(pats, p), f"{role}: context allows {p}");
    for p in IGNORE_EXCLUDE:
        check(not ignore_decision(pats, p), f"{role}: context excludes {p}");
    return pats


# ---------------------------------------------------------------------------
# Minimal YAML reader (only the subset used by the two compose files)
# ---------------------------------------------------------------------------
def _split_kv(s):
    if s.startswith(("\"", "'")):
        return None
    m = re.match(r"^([A-Za-z0-9_./-]+):(?:[ \t]+(.*)|[ \t]*)$", s)
    if not m:
        return None
    return m.group(1), (m.group(2) or "")


def _scalar(s):
    s = s.strip()
    if len(s) >= 2 and s[0] == '\"' and s[-1] == '\"':
        return json.loads(s)
    if len(s) >= 2 and s[0] == "'" and s[-1] == "'":
        return s[1:-1].replace("''", "'")
    if s == "true":
        return True
    if s == "false":
        return False
    if s in ("null", "~"):
        return None
    if re.fullmatch(r"-?\d+", s):
        return int(s)
    return s


def parse_yaml(text):
    lines = []
    for n, raw in enumerate(text.splitlines(), 1):
        if not raw.strip() or raw.lstrip().startswith("#"):
            continue
        prefix = raw[:len(raw) - len(raw.lstrip(" "))]
        if "\t" in prefix:
            raise ValueError(f"tab indentation at line {n}")
        lines.append((len(prefix), raw.strip(), n))
    pos = 0

    def block(indent):
        ind, content, n = lines[pos]
        if ind != indent:
            raise ValueError(f"unexpected indentation at line {n}")
        if content == "-" or content.startswith("- "):
            return seq(indent)
        return mapping(indent)

    def mapping(indent):
        nonlocal pos
        d = {}
        while pos < len(lines):
            ind, content, n = lines[pos]
            if ind < indent:
                break
            if ind > indent:
                raise ValueError(f"unexpected indentation at line {n}: {content!r}")
            if content.startswith("- "):
                break
            kv = _split_kv(content)
            if not kv:
                raise ValueError(f"not a mapping entry at line {n}: {content!r}")
            key, rest = kv
            if key in d:
                raise ValueError(f"duplicate key {key!r} at line {n}")
            pos += 1
            if rest == "":
                if pos < len(lines) and lines[pos][0] > indent:
                    d[key] = block(lines[pos][0])
                elif pos < len(lines) and lines[pos][0] == indent and lines[pos][1].startswith("- "):
                    d[key] = seq(indent)
                else:
                    d[key] = None
            else:
                d[key] = _scalar(rest)
        return d

    def seq(indent):
        nonlocal pos
        arr = []
        while pos < len(lines):
            ind, content, n = lines[pos]
            if ind < indent:
                break
            if ind > indent:
                raise ValueError(f"unexpected indentation at line {n}: {content!r}")
            if not content.startswith("- "):
                break
            item = content[2:].strip()
            pos += 1
            kv = _split_kv(item)
            if kv:
                key, rest = kv
                d = {}
                if rest == "":
                    if pos < len(lines) and lines[pos][0] > indent:
                        d[key] = block(lines[pos][0])
                    else:
                        d[key] = None
                else:
                    d[key] = _scalar(rest)
                if pos < len(lines) and lines[pos][0] > indent:
                    more = block(lines[pos][0])
                    if not isinstance(more, dict):
                        raise ValueError(f"list mapping followed by non-mapping at line {n}")
                    for k, v in more.items():
                        if k in d:
                            raise ValueError(f"duplicate key {k!r} in list item at line {n}")
                        d[k] = v
                arr.append(d)
            else:
                arr.append(_scalar(item))
        return arr

    if not lines:
        return {}
    if lines[0][0] != 0:
        raise ValueError("top-level YAML must start at column 0")
    value = block(0)
    if pos != len(lines):
        raise ValueError(f"unparsed YAML at line {lines[pos][2]}")
    return value


# ---------------------------------------------------------------------------
# Source-of-truth names (binary / env / cgroup)
# ---------------------------------------------------------------------------
manifest = tomllib.loads(read("crates/v2-node/Cargo.toml"))
bin_names = {b["name"] for b in manifest.get("bin", [])}
check(bin_names == {"personal-agent-v2-brain", "personal-agent-v2-worker"}, "source manifest defines both and only both V2 node binaries", str(sorted(bin_names)));
for b in manifest.get("bin", []):
    check((ROOT / "crates/v2-node" / b["path"]).is_file(), f"source bin path exists for {b['name']}");

lib_rs = read("crates/v2-node/src/lib.rs")
brain_env = set(re.findall(r'\"(PA_V2_BRAIN_[A-Z0-9_]+)\"', lib_rs))
worker_env = set(re.findall(r'\"(PA_V2_WORKER_[A-Z0-9_]+)\"', lib_rs))
check(brain_env == {
    "PA_V2_BRAIN_BIND", "PA_V2_BRAIN_DB", "PA_V2_BRAIN_PAIRING_CODE",
    "PA_V2_BRAIN_PAIRING_WORKER", "PA_V2_BRAIN_WORKER_ID",
    "PA_V2_BRAIN_WORKER_CREDENTIAL", "PA_V2_BRAIN_TLS_CERT_FILE",
    "PA_V2_BRAIN_TLS_KEY_FILE", "PA_V2_BRAIN_TLS_CLIENT_CA_FILE",
}, "v2-node source exposes exactly the documented Brain env names", str(sorted(brain_env)));
check(worker_env == {
    "PA_V2_WORKER_BRAIN_URL", "PA_V2_WORKER_INSTANCE_ID", "PA_V2_WORKER_PAIRING_CODE",
    "PA_V2_WORKER_ID", "PA_V2_WORKER_CREDENTIAL", "PA_V2_WORKER_CREDENTIAL_FILE",
    "PA_V2_WORKER_RECONNECT_INITIAL_MS",
    "PA_V2_WORKER_RECONNECT_MAX_MS", "PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS",
    "PA_V2_WORKER_TLS_CA_FILE", "PA_V2_WORKER_TLS_DOMAIN",
    "PA_V2_WORKER_TLS_CLIENT_CERT_FILE", "PA_V2_WORKER_TLS_CLIENT_KEY_FILE",
}, "v2-node source exposes exactly the documented Worker env names", str(sorted(worker_env)));
cgroup_src = read("crates/worker-v2/src/process_supervisor/mod.rs")
cgroup_env = {"PA_WORKER_CGROUP_ROOT"} if re.search(r'CGROUP_ROOT_ENV_VAR:\s*&str\s*=\s*"PA_WORKER_CGROUP_ROOT"', cgroup_src) else set()
check(cgroup_env == {"PA_WORKER_CGROUP_ROOT"}, "worker-v2 source reads PA_WORKER_CGROUP_ROOT");
allowed_worker_env = worker_env | cgroup_env

# ---------------------------------------------------------------------------
# Dockerfiles and ignore files
# ---------------------------------------------------------------------------
brain_pats = check_dockerfile("brain", "personal-agent-v2-worker", 10001, 10001, "/data")
worker_pats = check_dockerfile("worker", "personal-agent-v2-brain", 10002, 10002, "/workspace")
check(brain_pats == worker_pats, "both per-Dockerfile ignore files carry identical rules");
check(not (ROOT / "docker-compose.v2.yml").exists(), "no combined single docker-compose.v2.yml exists (Brain/Worker are separate compose projects)");
check((ROOT / "Dockerfile.v2.brain").is_file() and (ROOT / "Dockerfile.v2.worker").is_file(), "both independent V2 Dockerfiles exist");


# ---------------------------------------------------------------------------
# Env example files (non-comment KEY=VALUE only)
# ---------------------------------------------------------------------------
def env_doc(rel):
    text = read(rel)
    active, mentioned = {}, set()
    for n, raw in enumerate(text.splitlines(), 1):
        s = raw.strip()
        if not s:
            continue
        if s.startswith("#"):
            m = re.match(r"#\s*([A-Z][A-Z0-9_]*)=", s)
            if m:
                mentioned.add(m.group(1))
            continue
        m = re.match(r"^([A-Z][A-Z0-9_]*)=(.*)$", s)
        check(m is not None, f"{rel}: line {n} is KEY=VALUE (no export/quotes)", s[:50]);
        if m:
            active[m.group(1)] = m.group(2)
            mentioned.add(m.group(1))
    return text, active, mentioned

print("\n== Env examples ==")
brain_text, brain_active, brain_mentioned = env_doc("deploy/v2/brain.env.example")
worker_text, worker_active, worker_mentioned = env_doc("deploy/v2/worker.env.example")
check(set(brain_active) <= brain_env, "brain.env.example active keys are real Brain env names", str(set(brain_active) - brain_env));
check(brain_mentioned <= brain_env, "brain.env.example mentions only real Brain env names", str(brain_mentioned - brain_env));
for k in ("PA_V2_BRAIN_PAIRING_CODE", "PA_V2_BRAIN_WORKER_ID", "PA_V2_BRAIN_WORKER_CREDENTIAL", "PA_V2_BRAIN_TLS_CERT_FILE", "PA_V2_BRAIN_TLS_KEY_FILE", "PA_V2_BRAIN_TLS_CLIENT_CA_FILE"):
    check(k in brain_mentioned, f"brain.env.example documents {k}");
check(set(worker_active) <= allowed_worker_env, "worker.env.example active keys are real Worker/cgroup env names", str(set(worker_active) - allowed_worker_env));
check(worker_mentioned <= allowed_worker_env, "worker.env.example mentions only real Worker/cgroup env names", str(worker_mentioned - allowed_worker_env));
check("PA_V2_WORKER_BRAIN_URL" in worker_active and re.match(r"^https?://", worker_active["PA_V2_WORKER_BRAIN_URL"]), "worker.env.example sets PA_V2_WORKER_BRAIN_URL explicitly with http(s) URL", worker_active.get("PA_V2_WORKER_BRAIN_URL", ""));
check("brain:50071" not in worker_active.get("PA_V2_WORKER_BRAIN_URL", ""), "worker.env.example has no compose-service implicit hostname");
for k in ("PA_V2_WORKER_PAIRING_CODE", "PA_V2_WORKER_ID", "PA_V2_WORKER_CREDENTIAL", "PA_V2_WORKER_TLS_CA_FILE", "PA_V2_WORKER_TLS_DOMAIN", "PA_V2_WORKER_TLS_CLIENT_CERT_FILE", "PA_V2_WORKER_TLS_CLIENT_KEY_FILE", "PA_WORKER_CGROUP_ROOT"):
    check(k in worker_mentioned, f"worker.env.example documents {k}");


# ---------------------------------------------------------------------------
# Compose files
# ---------------------------------------------------------------------------
def check_common_compose(role, svc, doc, top_keys):
    check(set(doc.keys()) == top_keys, f"{role} compose top-level keys are only {sorted(top_keys)}", str(sorted(doc.keys())));
    check(list(doc["services"].keys()) == [role], f"{role} compose defines exactly one service named {role}", str(list(doc['services'].keys())));
    check(svc["build"] == {"context": ".", "dockerfile": f"Dockerfile.v2.{role}"}, f"{role} compose builds {role} from its own Dockerfile", str(svc.get('build')));
    check(svc["image"] == f"personal-agent-v2-{role}:local", f"{role} compose uses a distinct V2 image tag");
    check(svc.get("read_only") is True, f"{role} compose enables read_only root filesystem");
    check(svc.get("cap_drop") == ["ALL"], f"{role} compose drops all capabilities");
    check("no-new-privileges:true" in (svc.get("security_opt") or []), f"{role} compose sets no-new-privileges");
    check("privileged" not in svc, f"{role} compose never sets privileged");
    for forbidden in ("pid", "ipc", "uts", "userns_mode", "devices", "depends_on"):
        check(forbidden not in svc, f"{role} compose has no {forbidden} setting");
    check(svc.get("stop_signal") == "SIGINT", f"{role} compose stops with SIGINT for graceful shutdown");
    check("networks" not in doc, f"{role} compose declares no shared top-level network");
    check(str(svc.get("env_file")) == str([f"./deploy/v2/{role}.env"]), f"{role} compose requires ./deploy/v2/{role}.env", str(svc.get("env_file")));
    check((ROOT / f"deploy/v2/{role}.env.example").is_file(), f"{role} env example exists for the env_file");
    env = svc.get("environment") or {}
    return env

print("\n== Compose files ==")
brain_text_comp = read("docker-compose.v2.brain.yml")
worker_text_comp = read("docker-compose.v2.worker.yml")
brain_comp = parse_yaml(brain_text_comp)
worker_comp = parse_yaml(worker_text_comp)
check(brain_comp.get("name") == "personal-agent-v2-brain" and worker_comp.get("name") == "personal-agent-v2-worker", "compose project names are distinct");
brain_svc = brain_comp["services"]["brain"]
worker_svc = worker_comp["services"]["worker"]
brain_cenv = check_common_compose("brain", brain_svc, brain_comp, {"name", "services", "volumes"})
worker_cenv = check_common_compose("worker", worker_svc, worker_comp, {"name", "services"})
check(brain_cenv == {"PA_V2_BRAIN_BIND": "0.0.0.0:50071", "PA_V2_BRAIN_DB": "/data/brain.sqlite3"}, "brain compose fixes only container bind 0.0.0.0:50071 and DB /data/brain.sqlite3", str(brain_cenv));
check(set(brain_cenv) <= brain_env, "brain compose environment uses real Brain env names");
check("environment" not in worker_svc, "worker compose sets no inline environment/URL default (worker.env only)");
check("network_mode" not in brain_svc, "brain compose uses an isolated bridge network, not host networking");
check(worker_svc.get("network_mode") == "host", "worker compose uses host networking (Linux) to reach an explicit URL");
check(not any("PA_V2_WORKER_BRAIN_URL" in ln for ln in worker_text_comp.splitlines() if not ln.lstrip().startswith("#")), "worker compose never defaults or hardcodes PA_V2_WORKER_BRAIN_URL");
check("PA_V2_WORKER_BRAIN_URL" in worker_text_comp, "worker compose comments point at explicit PA_V2_WORKER_BRAIN_URL requirement");
brain_ports = brain_svc.get("ports") or []
check(len(brain_ports) == 1 and brain_ports[0].get("target") == 50071 and brain_ports[0].get("host_ip") == "127.0.0.1" and brain_ports[0].get("protocol") == "tcp" and brain_ports[0].get("published") == "${PA_V2_BRAIN_HOST_PORT:-50071}", "brain publishes only 127.0.0.1:<port> -> 50071/tcp", str(brain_ports));
check("ports" not in worker_svc, "worker compose publishes no ports");
brain_vols = brain_svc.get("volumes") or []
check(any(v.get("type") == "volume" and v.get("source") == "brain-data" and v.get("target") == "/data" for v in brain_vols if isinstance(v, dict)), "brain mounts named brain-data volume at /data");
check(any(v.get("type") == "bind" and v.get("source") == "./deploy/v2/secrets" and v.get("target") == "/run/secrets" and v.get("read_only") is True for v in brain_vols if isinstance(v, dict)), "brain mounts ./deploy/v2/secrets read-only at /run/secrets");
check(len(brain_vols) == 2, "brain has exactly the data volume and read-only secrets bind", str(brain_vols));
check((ROOT / "deploy/v2/secrets").is_dir(), "deploy/v2/secrets directory exists for compose bind sources");
check(brain_comp.get("volumes", {}).get("brain-data", {}).get("name") == "personal-agent-v2-brain-data", "brain volume is fixed-name personal-agent-v2-brain-data");
check(brain_svc.get("tmpfs") == ["/tmp:rw,noexec,nosuid,nodev,size=16m"], "brain tmpfs is only /tmp with safe options", str(brain_svc.get("tmpfs")));
worker_vols = worker_svc.get("volumes") or []
check(len(worker_vols) == 1 and worker_vols[0].get("type") == "bind" and worker_vols[0].get("source") == "./deploy/v2/secrets" and worker_vols[0].get("target") == "/run/secrets" and worker_vols[0].get("read_only") is True, "worker compose mounts no persistent volume (only the read-only secrets bind)", str(worker_vols));
check(worker_svc.get("tmpfs") == ["/tmp:rw,noexec,nosuid,nodev,size=64m", "/workspace:rw,noexec,nosuid,nodev,size=256m,mode=1777"], "worker tmpfs is only ephemeral /tmp and /workspace with safe options", str(worker_svc.get("tmpfs")));
check(worker_svc.get("restart") == "on-failure" and brain_svc.get("restart") == "unless-stopped", "restart policies are on-failure for Worker and unless-stopped for Brain");


# ---------------------------------------------------------------------------
# systemd units and optional drop-in example
# ---------------------------------------------------------------------------
def parse_unit(rel):
    sections = {}
    section = None
    for n, raw in enumerate(read(rel).splitlines(), 1):
        s = raw.strip()
        if not s or s.startswith(("#", ";")):
            continue
        if s.startswith("[") and s.endswith("]"):
            section = s[1:-1].strip()
            if section in sections:
                raise ValueError(f"{rel}:{n}: duplicate section {section}")
            sections[section] = []
            continue
        if section is None or "=" not in s:
            raise ValueError(f"{rel}:{n}: expected Key=Value in a section: {s!r}")
        key, value = s.split("=", 1)
        sections[section].append((key.strip(), value.strip()))
    return sections


UNIT_KEYS = {
    "Unit": {"Description", "Documentation", "After", "Wants", "StartLimitIntervalSec", "StartLimitBurst"},
    "Install": {"WantedBy", "RequiredBy"},
    "Service": {
        "Type", "User", "Group", "ExecStart", "ExecStartPre", "ExecStartPost", "ExecReload",
        "EnvironmentFile", "Environment", "Restart", "RestartSec", "KillSignal", "KillMode",
        "TimeoutStopSec", "NoNewPrivileges", "ProtectSystem", "ProtectHome", "PrivateTmp",
        "PrivateDevices", "ProtectKernelTunables", "ProtectKernelModules", "ProtectKernelLogs",
        "ProtectClock", "ProtectHostname", "ProtectControlGroups", "ProtectProc", "RestrictNamespaces",
        "RestrictRealtime", "RestrictSUIDSGID", "LockPersonality", "RestrictAddressFamilies",
        "SystemCallArchitectures", "CapabilityBoundingSet", "AmbientCapabilities", "UMask",
        "WorkingDirectory", "RuntimeDirectory", "RuntimeDirectoryMode", "ReadWritePaths", "StateDirectory",
        "StateDirectoryMode", "Delegate", "RemainAfterExit", "DynamicUser", "Slice", "DelegateSubgroup",
    },
}


def get_all(unit, key):
    return [v for sec in unit.values() for k, v in sec if k == key]


def get_single(unit, section, key, rel):
    vals = [v for k, v in unit.get(section, []) if k == key]
    check(len(vals) == 1, f"{rel}: [{section}] has exactly one {key}", str(vals));
    return vals[0] if vals else None


def check_unit_schema(unit, rel):
    for sec, entries in unit.items():
        check(sec in UNIT_KEYS, f"{rel}: known systemd section [{sec}]");
        for key, _ in entries:
            check(key in UNIT_KEYS.get(sec, set()), f"{rel}: [{sec}] key {key} is a checked-in allowlisted real directive");
    seen = {}
    for sec, entries in unit.items():
        for key, _ in entries:
            if key == "Environment":
                continue
            if (sec, key) in seen:
                check(False, f"{rel}: duplicate [{sec}] {key}");
            seen[(sec, key)] = True


print("\n== systemd units ==")
brain_unit_rel = "deploy/v2/systemd/personal-agent-v2-brain.service"
worker_unit_rel = "deploy/v2/systemd/personal-agent-v2-worker.service"
dropin_rel = "deploy/v2/systemd/personal-agent-v2-worker.service.d/10-cgroup-delegation.conf.example"
brain_unit = parse_unit(brain_unit_rel)
worker_unit = parse_unit(worker_unit_rel)
dropin_unit = parse_unit(dropin_rel)
check_unit_schema(brain_unit, brain_unit_rel)
check_unit_schema(worker_unit, worker_unit_rel)
check_unit_schema(dropin_unit, dropin_rel)
check(list(brain_unit.keys()) == ["Unit", "Service", "Install"] and list(worker_unit.keys()) == ["Unit", "Service", "Install"], "both units have only [Unit] [Service] [Install]");
for unit, role, rel in ((brain_unit, "brain", brain_unit_rel), (worker_unit, "worker", worker_unit_rel)):
    check(get_single(unit, "Unit", "Description", rel) and "experimental" in get_single(unit, "Unit", "Description", rel), f"{role} unit marked experimental");
    check(get_single(unit, "Service", "Type", rel) == "exec", f"{role} unit Type=exec");
    check(get_single(unit, "Service", "ExecStart", rel) == f"/usr/local/bin/personal-agent-v2-{role}", f"{role} unit ExecStart is the real binary path with no invented flags", str(get_single(unit, 'Service', 'ExecStart', rel)));
    check(get_all(unit, "ExecStartPre") == [] and get_all(unit, "ExecStartPost") == [] and get_all(unit, "ExecReload") == [], f"{role} unit has no invented ExecStartPre/Post/Reload commands");
    check(get_single(unit, "Service", "EnvironmentFile", rel) == f"/etc/personal-agent-v2/{role}.env", f"{role} unit reads /etc/personal-agent-v2/{role}.env");
    check(get_single(unit, "Service", "Restart", rel) == "on-failure", f"{role} unit Restart=on-failure");
    check(get_single(unit, "Service", "NoNewPrivileges", rel) == "yes", f"{role} unit NoNewPrivileges=yes");
    check(get_single(unit, "Service", "ProtectSystem", rel) == "strict", f"{role} unit ProtectSystem=strict");
    check(get_single(unit, "Service", "ProtectHome", rel) == "yes", f"{role} unit ProtectHome=yes");
    check(get_single(unit, "Service", "PrivateTmp", rel) == "yes", f"{role} unit PrivateTmp=yes");
    check(get_single(unit, "Service", "ProtectControlGroups", rel) == "yes", f"{role} unit ProtectControlGroups=yes by default");
    check(get_single(unit, "Service", "KillSignal", rel) == "SIGINT", f"{role} unit KillSignal=SIGINT (tokio graceful path)");
    check(get_single(unit, "Service", "CapabilityBoundingSet", rel) == "" and get_single(unit, "Service", "AmbientCapabilities", rel) == "", f"{role} unit drops all capabilities");
    check(get_single(unit, "Service", "UMask", rel) == "0077", f"{role} unit UMask=0077");
    check(get_single(unit, "Service", "RestrictAddressFamilies", rel) == "AF_INET AF_INET6 AF_UNIX", f"{role} unit restricts address families");
    check(get_single(unit, "Install", "WantedBy", rel) == "multi-user.target", f"{role} unit installs into multi-user.target");
    check("Delegate" not in [k for sec in unit.values() for k, _ in sec], f"{role} unit does not delegate cgroups by default");
buser = get_single(brain_unit, "Service", "User", brain_unit_rel)
bgroup = get_single(brain_unit, "Service", "Group", brain_unit_rel)
wuser = get_single(worker_unit, "Service", "User", worker_unit_rel)
wgroup = get_single(worker_unit, "Service", "Group", worker_unit_rel)
check(buser == "personal-agent-v2-brain" and bgroup == "personal-agent-v2-brain", "brain unit uses its own service user/group");
check(wuser == "personal-agent-v2-worker" and wgroup == "personal-agent-v2-worker", "worker unit uses its own service user/group");
check({buser, wuser} == {"personal-agent-v2-brain", "personal-agent-v2-worker"}, "Brain and Worker systemd units run as distinct users");
check(get_single(brain_unit, "Service", "WorkingDirectory", brain_unit_rel) == "/var/lib/personal-agent-v2-brain", "brain unit WorkingDirectory is its StateDirectory");
check(get_single(brain_unit, "Service", "StateDirectory", brain_unit_rel) == "personal-agent-v2-brain", "brain unit StateDirectory=personal-agent-v2-brain");
check(get_single(brain_unit, "Service", "StateDirectoryMode", brain_unit_rel) == "0700", "brain unit StateDirectoryMode=0700");
check(get_single(brain_unit, "Service", "ReadWritePaths", brain_unit_rel) == "/var/lib/personal-agent-v2-brain", "brain unit ReadWritePaths is ONLY its data directory");
brain_unit_env = get_all(brain_unit, "Environment")
check(brain_unit_env == ["PA_V2_BRAIN_BIND=127.0.0.1:50071", "PA_V2_BRAIN_DB=/var/lib/personal-agent-v2-brain/brain.sqlite3"], "brain unit Environment sets only loopback bind and durable DB path", str(brain_unit_env));
check(all(e.split("=", 1)[0] in brain_env for e in brain_unit_env), "brain unit Environment keys are real Brain env names");
check(get_single(worker_unit, "Service", "WorkingDirectory", worker_unit_rel) == "/run/personal-agent-v2-worker" and get_single(worker_unit, "Service", "RuntimeDirectory", worker_unit_rel) == "personal-agent-v2-worker", "worker unit uses ephemeral RuntimeDirectory as WorkingDirectory");
check(get_single(worker_unit, "Service", "RuntimeDirectoryMode", worker_unit_rel) == "0700", "worker unit RuntimeDirectoryMode=0700");
check(get_all(worker_unit, "ReadWritePaths") == [], "worker unit has NO ReadWritePaths (no persistent writable path by default)");
check(get_all(worker_unit, "StateDirectory") == [], "worker unit has NO StateDirectory");
worker_unit_env = get_all(worker_unit, "Environment")
check(worker_unit_env == [], "worker unit sets no inline environment (explicit URL/auth only in worker.env)", str(worker_unit_env));
check(not any("PA_V2_WORKER_BRAIN_URL" in ln for ln in read(worker_unit_rel).splitlines() if not ln.lstrip().startswith("#")), "worker unit file never hardcodes/defaults PA_V2_WORKER_BRAIN_URL in any directive");
# Drop-in example.
check(dropin_rel.endswith(".conf.example") and (ROOT / dropin_rel).is_file(), "cgroup delegation is only an inert .conf.example drop-in");
check(get_single(dropin_unit, "Service", "Delegate", dropin_rel) == "yes", "drop-in example: Delegate=yes");
check(get_single(dropin_unit, "Service", "ProtectControlGroups", dropin_rel) == "no", "drop-in example: ProtectControlGroups=no only in the optional Worker override");
dropin_env = get_all(dropin_unit, "Environment")
check(dropin_env == ["PA_WORKER_CGROUP_ROOT=/sys/fs/cgroup/system.slice/personal-agent-v2-worker.service"], "drop-in example sets PA_WORKER_CGROUP_ROOT to the unit's system slice cgroup", str(dropin_env));
check(dropin_env and dropin_env[0].split("=", 1)[0] in allowed_worker_env, "drop-in env key is a real worker-v2 env name");


# ---------------------------------------------------------------------------
# README safety / accuracy statements
# ---------------------------------------------------------------------------
print("\n== README ==")
readme = read("deploy/v2/README.md")
README_REQUIRED = [
    "实验性", "生产硬化", "Docker", "未实际", "未执行", "未构建",
    "docker-compose.v2.brain.yml", "docker-compose.v2.worker.yml", "Dockerfile.v2.brain", "Dockerfile.v2.worker",
    "PA_V2_WORKER_BRAIN_URL", "PA_V2_BRAIN_BIND", "PA_V2_BRAIN_DB", "PA_V2_BRAIN_PAIRING_CODE",
    "PA_V2_BRAIN_WORKER_ID", "PA_V2_BRAIN_WORKER_CREDENTIAL", "PA_V2_WORKER_PAIRING_CODE",
    "PA_V2_WORKER_ID", "PA_V2_WORKER_CREDENTIAL", "PA_V2_WORKER_TLS_CA_FILE", "PA_V2_WORKER_TLS_DOMAIN",
    "PA_V2_BRAIN_TLS_CERT_FILE", "PA_V2_BRAIN_TLS_KEY_FILE", "PA_V2_BRAIN_TLS_CLIENT_CA_FILE",
    "PA_WORKER_CGROUP_ROOT", "clear_env", "/proc/", "没有 admin API", "不能从外部", "不存在隐式空闲调度",
    "cgroup", "process-group", "privileged", "Delegate=yes", "ProtectControlGroups=no",
    "personal-agent-v2-brain-data", "ReadWritePaths", "StateDirectory", "RuntimeDirectory",
    "systemctl disable --now", "deploy/v2/secrets", "0600", "v2-container-smoke",
]
for needle in README_REQUIRED:
    check(needle in readme, f"README documents {needle!r}");
check("已完整部署验收" not in readme and "完整部署验收通过" not in readme, "README makes no full deployment acceptance claim");
check(readme.count("```") % 2 == 0, "README code fences are balanced");


print("\n" + "=" * 72)
if FAILURES:
    print(f"RESULT: FAIL — {len(FAILURES)} failed, {PASSED} passed")
    for name, detail in FAILURES:
        print(f"  - {name}" + (f" :: {detail}" if detail else ""))
    sys.exit(1)
print(f"RESULT: PASS — {PASSED} static checks passed, 0 failed")
print("NOTE: static checks only; this script did not build or run Docker images or start systemd units. Real CI build/Compose results are recorded in deploy/v2/README.md.")
