"use client";

import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";

type Job = {
  id: string;
  status: string;
  attempt: number;
  maxAttempts: number;
  shell: string | null;
  command: string[] | null;
  program: { name: string; version: string | null } | null;
  args: string[];
  isolation: string | null;
  exitCode: number | null;
  lastError: string | null;
  lease: { owner: string; expiresAt: string } | null;
  caller?: string | null;
  dependsOn?: string[];
  callbackUrl?: string | null;
  conflicts?: string[];
};
type Program = { name: string; kind: string; runtime: string; current: string; args: string[]; entry?: string };
type Release = { version: string; entry: string; checksum: string; publishedAt: string; runtime: string; kind: string; args: string[] };
type Attempt = { attempt: number; status: string; exitCode: number | null; error: string | null; at: string };

const NAV = [
  ["overview", "总览"],
  ["programs", "程序"],
  ["jobs", "任务"],
  ["submit", "提交"],
  ["workers", "节点"],
  ["cron", "定时"],
  ["data", "数据"],
  ["kv", "KV"],
] as const;

async function api(path: string, opts?: RequestInit) {
  const res = await fetch(path, opts);
  const text = await res.text();
  let body: unknown = null;
  try { body = text ? JSON.parse(text) : null; } catch { body = { error: text }; }
  if (!res.ok) {
    const message = body && typeof body === "object" && "error" in body ? String((body as { error: unknown }).error) : res.statusText;
    throw new Error(message);
  }
  return body;
}

function placeholderKey(value: string) {
  const text = value.trim();
  if (!text) return true;
  if (/^(your[_-]|placeholder|changeme|example)/i.test(text)) return true;
  if (/your[_-][a-z0-9_-]*key/i.test(text)) return true;
  return false;
}

function configField(text: string, name: string) {
  const needle = `${name}:`;
  let from = 0;
  while (from < text.length) {
    const at = text.indexOf(needle, from);
    if (at < 0) return "";
    const prev = at === 0 ? "" : text[at - 1] ?? "";
    if (prev && /[A-Za-z0-9_]/.test(prev)) { from = at + 1; continue; }
    const rest = text.slice(at + needle.length).trim();
    const quoted = rest.match(/^"([^"]*)"|^'([^']*)'/);
    if (!quoted) return "";
    return quoted[1] ?? quoted[2] ?? "";
  }
  return "";
}

function redactConfig(text: string) {
  return text.replace(/api_key\s*:\s*(?:"[^"]*"|'[^']*')/g, 'api_key: "••••"');
}

function jobLabel(job: Job) {
  if (job.program) return `${job.program.name}${job.args.length ? ` ${job.args.join(" ")}` : ""}`;
  if (job.shell) return job.shell;
  return (job.command ?? []).join(" ");
}

const STATUS_TEXT: Record<string, string> = {
  queued: "排队",
  running: "运行",
  succeeded: "成功",
  failed: "失败",
  cancelled: "取消",
};

function statusText(status: string) {
  return STATUS_TEXT[status] ?? status;
}

function statusClass(status: string) {
  if (status === "succeeded") return "ok";
  if (status === "failed" || status === "cancelled") return "bad";
  if (status === "running") return "run";
  return "wait";
}

function when(iso: string) {
  const at = Date.parse(iso);
  if (!Number.isFinite(at)) return iso;
  const delta = at - Date.now();
  const abs = Math.abs(delta);
  const text = abs < 60_000 ? `${Math.max(1, Math.round(abs / 1000))} 秒` : abs < 3_600_000 ? `${Math.round(abs / 60_000)} 分钟` : `${Math.round(abs / 3_600_000)} 小时`;
  return delta >= 0 ? `${text}后` : `${text}前`;
}

function Field({ id, label, children }: { id: string; label: string; children: ReactNode }) {
  return (
    <div className="field">
      <label htmlFor={id}>{label}</label>
      {children}
    </div>
  );
}

const WORK_NAV = NAV.filter(([id]) => id !== "data" && id !== "kv");
const DATA_NAV = NAV.filter(([id]) => id === "data" || id === "kv");

function placeOf(raw: string) {
  const [path, query = ""] = (raw || "overview").split("?");
  const [page, arg] = path.split("/");
  return { page: page || "overview", arg, query };
}

export function Console() {
  const [place, setPlace] = useState({ page: "overview", arg: undefined as string | undefined, query: "" });
  const [meta, setMeta] = useState("连接中");
  useEffect(() => {
    const read = () => setPlace(placeOf(location.hash.replace(/^#/, "")));
    read();
    window.addEventListener("hashchange", read);
    api("/health").then((body) => {
      const health = body as { fallback?: boolean; auth?: boolean; endpoint?: string };
      const where = health.fallback ? "临时存储，重启就没了" : "已接上 s3dfs";
      const auth = health.auth ? "已开令牌" : "未开令牌";
      setMeta(`${where} · ${auth}`);
    }).catch(() => setMeta("连不上接口"));
    const timer = setInterval(read, 4000);
    return () => { window.removeEventListener("hashchange", read); clearInterval(timer); };
  }, []);
  const { page, arg, query } = place;
  const title = NAV.find((item) => item[0] === page)?.[1] ?? "总览";
  return (
    <div className="app">
      <aside>
        <img className="logo" src="/stardust-logo.jpg" alt="" />
        <h1 className="brand">星际尘埃</h1>
        <p className="brand-note">任务放在 s3dfs。worker 领走后跑一个进程。</p>
        <nav>
          <p className="nav-label">任务</p>
          {WORK_NAV.map(([id, label]) => (
            <a key={id} className={page === id ? "active" : ""} href={`#${id}`}>{label}</a>
          ))}
          <p className="nav-label">数据</p>
          {DATA_NAV.map(([id, label]) => (
            <a key={id} className={page === id ? "active" : ""} href={`#${id}`}>{label}</a>
          ))}
        </nav>
      </aside>
      <main>
        <header className="top">
          <h2>{arg && page === "jobs" ? arg : arg && page === "programs" ? arg : title}</h2>
          <div className="meta">{meta}</div>
        </header>
        <View page={page ?? "overview"} arg={arg} query={query} />
      </main>
    </div>
  );
}

function View({ page, arg, query }: { page: string; arg?: string; query: string }) {
  if (page === "programs" && arg) return <ProgramDetail name={arg} />;
  if (page === "programs") return <Programs />;
  if (page === "jobs" && arg) return <JobDetail id={arg} />;
  if (page === "jobs") return <Jobs query={query} />;
  if (page === "submit") return <Submit programHint={new URLSearchParams(query).get("program") ?? ""} />;
  if (page === "workers") return <Workers />;
  if (page === "cron") return <CronPage />;
  if (page === "data") return <DataPage />;
  if (page === "kv") return <KvPage />;
  return <Overview />;
}

type OverviewBody = {
  counts: Record<string, number>;
  workers: { alive: number; total: number; claimFailures?: number; restarts?: number };
  programs: number;
  recent: Job[];
  queue?: { depth: number; leased: number; unreachable: string[] };
  s3dfs?: { ok: boolean; ms: number };
};

function Overview() {
  const [body, setBody] = useState<OverviewBody | null>(null);
  const [error, setError] = useState("");
  const load = useCallback(() => {
    api("/v1/overview").then((value) => setBody(value as OverviewBody)).catch((err: Error) => setError(err.message));
  }, []);
  useEffect(() => {
    load();
    const timer = setInterval(load, 4000);
    return () => clearInterval(timer);
  }, [load]);
  if (error) return <p className="err">{error}</p>;
  if (!body) return <p className="muted">正在读取总览。</p>;
  const failures = body.workers.claimFailures ?? 0;
  const s3 = body.s3dfs;
  const cards: Array<[string | number, string, string, string]> = [
    [body.counts.queued ?? 0, "记录排队", "wait", "jobs?status=queued"],
    [body.counts.running ?? 0, "运行中", "run", "jobs?status=running"],
    [body.counts.succeeded ?? 0, "成功", "ok", "jobs?status=succeeded"],
    [body.counts.failed ?? 0, "失败", "bad", "jobs?status=failed"],
    [`${body.workers.alive}/${body.workers.total}`, "节点", "", "workers"],
    [body.queue?.depth ?? 0, "待领", "", "jobs?status=queued"],
    [failures, "领取失败", failures > 0 ? "bad" : "", "jobs?status=failed"],
    [s3 ? (s3.ok ? "正常" : "超时") : "—", "存储", s3?.ok === false ? "bad" : "ok", ""],
  ];
  const unreachable = body.queue?.unreachable ?? [];
  return (
    <>
      <div className="cards">
        {cards.map(([n, label, cls, href]) => (
          <button className="card" key={label} type="button" onClick={() => { if (href) location.hash = href; }}>
            <div className={`n ${cls}`}>{n}</div>
            <div className="l">{label}</div>
          </button>
        ))}
      </div>
      <p className="muted">记录排队是全部还没开始的任务。待领是内存里还没被领走的条数。</p>
      <section className="panel">
        <p className="muted">
          程序 {body.programs} 个。下面是最近的任务。
          {unreachable.length > 0 ? ` 队列联系不上：${unreachable.join("、")}。` : ""}
        </p>
        <JobTable jobs={body.recent} />
      </section>
    </>
  );
}

function Programs() {
  const [rows, setRows] = useState<Program[] | null>(null);
  const [error, setError] = useState("");
  const [msg, setMsg] = useState("");
  useEffect(() => {
    api("/v1/programs").then((body) => setRows((body as { programs: Program[] }).programs)).catch((err: Error) => setError(err.message));
  }, []);
  if (error) return <p className="err">{error}</p>;
  if (!rows) return <p className="muted">正在读取程序。</p>;
  return (
    <>
      <section className="panel">
        <table>
          <thead><tr><th>名字</th><th>类型</th><th>运行时</th><th>当前版本</th><th>默认参数</th></tr></thead>
          <tbody>
            {rows.length === 0 ? <tr><td colSpan={5} className="muted">还没有程序。下面可以登记，或先用 <a className="jump" href="#submit">提交</a> 跑一条临时命令。</td></tr> : rows.map((p) => (
              <tr key={p.name}>
                <td><button className="jump" type="button" onClick={() => { location.hash = `programs/${p.name}`; }}>{p.name}</button></td>
                <td>{p.kind}</td><td>{p.runtime}</td><td>{p.current}</td><td>{(p.args || []).join(" ")}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </section>
      <p className="muted">先用已有程序 <a className="jump" href="#submit">提交一条任务</a>。要放上自己的脚本，再打开下面的登记。</p>
      <details className="panel">
        <summary>登记一个新程序</summary>
        <p className="muted">脚本贴在下面。二进制用 base64。登记后各节点会拉到本地再跑。</p>
        <form onSubmit={async (ev) => {
          ev.preventDefault();
          const fd = new FormData(ev.currentTarget);
          setMsg("提交中");
          try {
            await api(`/v1/programs/${encodeURIComponent(String(fd.get("name")))}`, {
              method: "PUT",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({
                version: fd.get("version"), kind: fd.get("kind"), runtime: fd.get("runtime"), entry: fd.get("entry"),
                args: String(fd.get("args") || "").split(/\s+/).filter(Boolean),
                artifactText: fd.get("artifactText"), configText: fd.get("configText"),
              }),
            });
            location.hash = `programs/${fd.get("name")}`;
          } catch (err) { setMsg(err instanceof Error ? err.message : String(err)); }
        }}>
          <div className="split">
            <Field id="prog-name" label="名字"><input id="prog-name" name="name" required /></Field>
            <Field id="prog-version" label="版本"><input id="prog-version" name="version" defaultValue="1.0.0" required /></Field>
          </div>
          <div className="split">
            <Field id="prog-kind" label="类型">
              <select id="prog-kind" name="kind"><option value="program">程序</option><option value="agent">代理</option></select>
            </Field>
            <Field id="prog-runtime" label="运行时">
              <select id="prog-runtime" name="runtime"><option value="shell">shell</option><option value="node">node</option><option value="python">python</option><option value="binary">binary</option></select>
            </Field>
          </div>
          <Field id="prog-entry" label="入口文件名"><input id="prog-entry" name="entry" defaultValue="run.sh" /></Field>
          <Field id="prog-args" label="默认参数，空格分开"><input id="prog-args" name="args" placeholder="dag run show_time" /></Field>
          <Field id="prog-text" label="程序文本"><textarea id="prog-text" name="artifactText" defaultValue={"#!/bin/sh\necho 星际尘埃\n"} /></Field>
          <Field id="prog-config" label="配置"><textarea id="prog-config" name="configText" /></Field>
          <p className="actions" style={{ marginTop: 12 }}><button type="submit">登记</button><span className="muted">{msg}</span></p>
        </form>
      </details>
    </>
  );
}

function ProgramDetail({ name }: { name: string }) {
  const [release, setRelease] = useState<Release | null>(null);
  const [versions, setVersions] = useState<Release[]>([]);
  const [picked, setPicked] = useState("");
  const [config, setConfig] = useState("");
  const [error, setError] = useState("");
  useEffect(() => {
    api(`/v1/programs/${encodeURIComponent(name)}`).then(async (body) => {
      const found = body as { release: Release; versions: Release[] };
      setRelease(found.release);
      setVersions(found.versions);
      setPicked(found.release.version);
      const cfg = await api(`/v1/programs/${encodeURIComponent(name)}/config`) as { text: string };
      setConfig(cfg.text || "");
    }).catch((err: Error) => setError(err.message));
  }, [name]);
  if (error) return <p className="err">{error}</p>;
  if (!release) return <p className="muted">正在读取程序。</p>;
  return (
    <section className="panel">
      <p>{release.kind} · {release.runtime} · 当前 {release.version}</p>
      <p className="muted">入口 {release.entry}。默认参数 {(release.args || []).join(" ") || "无"}。校验 {release.checksum}</p>
      {name === "neo" ? <p className="muted">这是 NeoAgent 示例。默认任务是 dag run show_time，不需要模型密钥。对话和带 llm 的 DAG 要在提交页填写密钥。会话写在 data/neo。</p> : null}
      <h3>版本</h3>
      <table>
        <thead><tr><th>版本</th><th>入口</th><th>校验</th><th>发布时间</th></tr></thead>
        <tbody>
          {versions.map((v) => (
            <tr key={v.version}>
              <td><button className="jump" type="button" onClick={async () => {
                setPicked(v.version);
                const cfg = await api(`/v1/programs/${encodeURIComponent(name)}/config?version=${encodeURIComponent(v.version)}`) as { text: string };
                setConfig(cfg.text || "");
              }}>{v.version}{v.version === release.version ? " · 当前" : ""}</button></td>
              <td>{v.entry}</td><td>{v.checksum.slice(0, 12)}</td><td>{v.publishedAt}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <h3>配置 · {picked}</h3>
      <pre>{redactConfig(config) || "这个版本没有单独的配置对象。"}</pre>
      <p><a className="jump" href={`#submit?program=${encodeURIComponent(name)}`}>用它提交任务</a></p>
    </section>
  );
}

function Jobs({ query }: { query: string }) {
  const initial = new URLSearchParams(query).get("status") ?? "";
  const [status, setStatus] = useState(initial);
  const [program, setProgram] = useState("");
  const [jobs, setJobs] = useState<Job[] | null>(null);
  const [error, setError] = useState("");
  const load = useCallback(async (st: string, prog: string) => {
    const q = new URLSearchParams();
    if (st) q.set("status", st);
    if (prog) q.set("program", prog);
    const body = await api(`/v1/jobs?${q.toString()}`) as { jobs: Job[] };
    setJobs(body.jobs);
  }, []);
  useEffect(() => {
    setStatus(initial);
    load(initial, "").catch((err: Error) => setError(err.message));
  }, [initial, load]);
  if (error) return <p className="err">{error}</p>;
  return (
    <section className="panel">
      <div className="filters">
        <Field id="job-status" label="状态">
          <select id="job-status" value={status} onChange={(ev) => setStatus(ev.target.value)}>
            <option value="">全部</option>
            {Object.entries(STATUS_TEXT).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
          </select>
        </Field>
        <Field id="job-program" label="程序">
          <input id="job-program" value={program} onChange={(ev) => setProgram(ev.target.value)} />
        </Field>
        <button className="ghost" type="button" onClick={() => load(status, program.trim()).catch((err: Error) => setError(err.message))}>筛选</button>
      </div>
      {jobs ? <JobTable jobs={jobs} /> : <p className="muted">正在读取任务。</p>}
    </section>
  );
}

function Submit({ programHint }: { programHint: string }) {
  const [programs, setPrograms] = useState<Program[] | null>(null);
  const [mode, setMode] = useState<"program" | "command">("program");
  const [program, setProgram] = useState("");
  const [version, setVersion] = useState("");
  const [base, setBase] = useState("");
  const [model, setModel] = useState("");
  const [apiKey, setApiKey] = useState("");
  const [hint, setHint] = useState("从已登记的配置带出。占位符不会当成密钥。");
  const [msg, setMsg] = useState("");
  const [idem, setIdem] = useState("");
  useEffect(() => {
    setIdem(`ui-${Date.now().toString(36)}`);
    api("/v1/programs").then((body) => {
      const list = (body as { programs: Program[] }).programs;
      setPrograms(list);
      const hinted = programHint && list.some((item) => item.name === programHint);
      const initial = hinted ? programHint : list.some((item) => item.name === "neo") ? "neo" : (list[0]?.name ?? "");
      setProgram(initial);
    }).catch((err: Error) => setMsg(err.message));
  }, [programHint]);
  useEffect(() => {
    if (!program || mode !== "program") return;
    const query = version.trim() ? `?version=${encodeURIComponent(version.trim())}` : "";
    api(`/v1/programs/${encodeURIComponent(program)}/config${query}`).then((cfg) => {
      const text = String((cfg as { text?: string }).text ?? "");
      setBase(configField(text, "base_url"));
      setModel(configField(text, "name"));
      const key = configField(text, "api_key");
      if (placeholderKey(key)) {
        setApiKey("");
        setHint(key ? "登记的是占位密钥，调用模型前要另填一把。" : "配置里没有密钥。");
      } else {
        setApiKey(key);
        setHint("已带出登记的密钥。页面上以密码框显示，不会写进任务日志。");
      }
    }).catch((err: Error) => setHint(err.message));
  }, [program, version, mode]);
  if (!programs) return <p className="muted">正在读取程序。</p>;
  return (
    <section className="panel">
      <div className="tabs">
        <button type="button" className={mode === "program" ? "" : "ghost"} onClick={() => setMode("program")}>已登记程序</button>
        <button type="button" className={mode === "command" ? "" : "ghost"} onClick={() => setMode("command")}>临时命令</button>
      </div>
      <form onSubmit={async (ev) => {
        ev.preventDefault();
        const fd = new FormData(ev.currentTarget);
        const key = String(fd.get("idempotencyKey") || idem);
        const body: Record<string, unknown> = {
          idempotencyKey: key,
          timeoutSec: Number(fd.get("timeoutSec") || 120),
          maxAttempts: 1,
          priority: Number(fd.get("priority") || 0),
          delaySec: Number(fd.get("delaySec") || 0),
          caller: String(fd.get("caller") || "").trim() || undefined,
          callbackUrl: String(fd.get("callbackUrl") || "").trim() || undefined,
        };
        const depends = String(fd.get("dependsOn") || "").split(/[\s,]+/).filter(Boolean);
        if (depends.length) body.dependsOn = depends;
        if (mode === "command") {
          body.shell = String(fd.get("shell") || "");
        } else {
          body.program = program;
          if (version.trim()) body.programVersion = version.trim();
          const prompt = String(fd.get("prompt") || "").trim();
          if (prompt) body.args = [prompt];
          if (base.trim()) body.llmBaseUrl = base.trim();
          if (model.trim()) body.llmModel = model.trim();
          if (apiKey && !placeholderKey(apiKey)) body.llmApiKey = apiKey;
        }
        setMsg("提交中");
        try {
          const res = await api("/v1/jobs", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) }) as { job: Job };
          location.hash = `jobs/${res.job.id}`;
        } catch (err) { setMsg(err instanceof Error ? err.message : String(err)); }
      }}>
        <h3 className="section">跑什么</h3>
        {mode === "program" ? (
          <div>
            <Field id="submit-program" label="程序">
              <select id="submit-program" value={program} onChange={(ev) => setProgram(ev.target.value)}>
                {programs.length === 0 ? <option value="">还没有程序</option> : programs.map((p) => (
                  <option key={p.name} value={p.name}>{p.name} · {(p.args || []).join(" ")}</option>
                ))}
              </select>
            </Field>
            <Field id="submit-version" label="版本，留空用当前版本">
              <input id="submit-version" value={version} onChange={(ev) => setVersion(ev.target.value)} />
            </Field>
            <Field id="submit-prompt" label="参数 / 提示词">
              <textarea id="submit-prompt" name="prompt" placeholder="查看上海的天气" />
            </Field>
            <p className="muted">整段作为一个参数。留空则用程序自己的默认参数，例如 neo 的 dag run show_time。</p>
            <div className="split">
              <Field id="submit-base" label="LLM 地址">
                <input id="submit-base" value={base} placeholder="https://api.deepseek.com/v1" onChange={(ev) => setBase(ev.target.value)} />
              </Field>
              <Field id="submit-model" label="模型">
                <input id="submit-model" value={model} placeholder="deepseek-chat" onChange={(ev) => setModel(ev.target.value)} />
              </Field>
            </div>
            <Field id="submit-key" label="API key">
              <input id="submit-key" type="password" autoComplete="off" value={apiKey} onChange={(ev) => setApiKey(ev.target.value)} />
            </Field>
            <p className="muted">{hint}</p>
          </div>
        ) : (
          <div>
            <Field id="submit-shell" label="命令">
              <textarea id="submit-shell" name="shell" defaultValue="echo 星际尘埃" />
            </Field>
            <p className="muted">整段交给 /bin/sh -c，空格和中文都会留在同一条命令里。</p>
          </div>
        )}
        <h3 className="section">何时跑、通知谁</h3>
        <Field id="submit-idem" label="幂等键">
          <input id="submit-idem" name="idempotencyKey" value={idem} onChange={(ev) => setIdem(ev.target.value)} />
        </Field>
        <p className="muted">同一次提交失败后不要改这把键，再点会回到同一条任务。</p>
        <Field id="submit-timeout" label="超时（秒）"><input id="submit-timeout" name="timeoutSec" defaultValue="120" /></Field>
        <Field id="submit-caller" label="调用方"><input id="submit-caller" name="caller" placeholder="用来计配额" /></Field>
        <Field id="submit-priority" label="优先级（-20–20，越小越先）"><input id="submit-priority" name="priority" defaultValue="0" /></Field>
        <Field id="submit-delay" label="延迟（秒）"><input id="submit-delay" name="delaySec" defaultValue="0" /></Field>
        <Field id="submit-deps" label="等这些任务成功"><input id="submit-deps" name="dependsOn" placeholder="job_… 用逗号分开" /></Field>
        <Field id="submit-callback" label="结束回调"><input id="submit-callback" name="callbackUrl" placeholder="https://example.com/hooks/stardust" /></Field>
        <p className="row" style={{ marginTop: 12 }}><button type="submit">提交</button><span className="muted">{msg}</span></p>
      </form>
    </section>
  );
}

function Workers() {
  const [rows, setRows] = useState<Array<{ id: string; hostname: string; stale: boolean; seenAt: string; currentJob: string | null; drain?: boolean }> | null>(null);
  const [error, setError] = useState("");
  const load = useCallback(() => {
    api("/v1/workers").then((body) => setRows((body as { workers: never }).workers)).catch((err: Error) => setError(err.message));
  }, []);
  useEffect(() => { load(); }, [load]);
  if (error) return <p className="err">{error}</p>;
  if (!rows) return <p className="muted">正在读取节点。</p>;
  return (
    <section className="panel">
      <div className="table-wrap">
      <table>
        <thead><tr><th>节点</th><th>主机</th><th>状态</th><th>心跳</th><th>当前任务</th><th>隔离</th><th></th></tr></thead>
        <tbody>
          {rows.length === 0 ? <tr><td colSpan={7} className="muted">还没有心跳。本机 worker 起来后会出现在这里。</td></tr> : rows.map((w) => (
            <tr key={w.id}>
              <td>{w.id}</td><td>{w.hostname}</td><td className={w.stale ? "bad" : "ok"}>{w.drain ? "排空中" : w.stale ? "超时" : "在线"}</td><td>{when(w.seenAt)}</td><td>{w.currentJob || "—"}</td><td>进程</td>
              <td className="actions">
                {w.drain ? (
                  <button className="ghost" type="button" onClick={async () => {
                    if (!confirm(`让 ${w.id} 重新领取任务？`)) return;
                    await api(`/v1/workers/${encodeURIComponent(w.id)}/drain`, { method: "DELETE" });
                    load();
                  }}>恢复</button>
                ) : (
                  <button className="ghost" type="button" onClick={async () => {
                    if (!confirm(`让 ${w.id} 不再领新任务？正在跑的会跑完。`)) return;
                    await api(`/v1/workers/${encodeURIComponent(w.id)}/drain`, { method: "POST" });
                    load();
                  }}>排空</button>
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      </div>
    </section>
  );
}

function DataPage() {
  const [prefix, setPrefix] = useState("data/");
  const [keys, setKeys] = useState<string[] | null>(null);
  const [text, setText] = useState("");
  const [error, setError] = useState("");
  const load = useCallback(async (value: string) => {
    const body = await api(`/v1/data?prefix=${encodeURIComponent(value || "data/")}`) as { keys: string[] };
    setKeys(body.keys.filter((key) => !key.endsWith("/")));
  }, []);
  useEffect(() => { load("data/").catch((err: Error) => setError(err.message)); }, [load]);
  if (error) return <p className="err">{error}</p>;
  return (
    <section className="panel">
      <p className="muted">这里的对象和任务共用。写入同名文件会盖掉原来的那份。</p>
      <div className="filters">
        <Field id="data-prefix" label="前缀">
          <input id="data-prefix" value={prefix} onChange={(ev) => setPrefix(ev.target.value)} />
        </Field>
        <button className="ghost" type="button" onClick={() => load(prefix).catch((err: Error) => setError(err.message))}>列出</button>
      </div>
      {keys === null ? <p className="muted">正在列出数据。</p> : keys.length === 0 ? <p className="muted">这个前缀下还没有对象。</p> : (
        <ul>{keys.map((key) => <li key={key}><button className="jump" type="button" onClick={async () => {
          const obj = await api(`/v1/data/object?key=${encodeURIComponent(key)}`) as { text: string };
          setText(obj.text);
        }}>{key}</button></li>)}</ul>
      )}
      {text ? <pre>{text}</pre> : null}
    </section>
  );
}

function KvPage() {
  const [ns, setNs] = useState("default");
  const [key, setKey] = useState("");
  const [text, setText] = useState("");
  const [items, setItems] = useState<Array<{ key: string; size: number }> | null>(null);
  const [shown, setShown] = useState("");
  const [error, setError] = useState("");
  const list = useCallback(async (namespace: string) => {
    const body = await api(`/v1/kv/${encodeURIComponent(namespace)}`) as { items: Array<{ key: string; size: number }> };
    setItems(body.items);
  }, []);
  useEffect(() => { list("default").catch((err: Error) => setError(err.message)); }, [list]);
  if (error) return <p className="err">{error}</p>;
  return (
    <section className="panel">
      <div className="split">
        <form onSubmit={async (ev) => {
          ev.preventDefault();
          await api(`/v1/kv/${encodeURIComponent(ns)}/item`, { method: "PUT", headers: { "content-type": "application/json" }, body: JSON.stringify({ key, text }) });
          await list(ns);
        }}>
          <p className="muted">删除会立刻抹掉这个键。先确认名字。</p>
          <Field id="kv-ns" label="namespace"><input id="kv-ns" value={ns} onChange={(ev) => setNs(ev.target.value)} /></Field>
          <Field id="kv-key" label="key"><input id="kv-key" value={key} onChange={(ev) => setKey(ev.target.value)} /></Field>
          <Field id="kv-text" label="值"><textarea id="kv-text" value={text} onChange={(ev) => setText(ev.target.value)} /></Field>
          <p className="actions" style={{ marginTop: 12 }}>
            <button type="submit">写入</button>
            <button className="ghost" type="button" onClick={async () => {
              if (!confirm(`删除 ${ns} / ${key}？`)) return;
              await api(`/v1/kv/${encodeURIComponent(ns)}/item?key=${encodeURIComponent(key)}`, { method: "DELETE" });
              await list(ns);
            }}>删除</button>
          </p>
        </form>
        <div>
          <button className="ghost" type="button" onClick={() => list(ns).catch((err: Error) => setError(err.message))}>列出</button>
          {items === null ? <p className="muted">正在读取 KV。</p> : items.length === 0 ? <p className="muted">这个 namespace 是空的。</p> : (
            <ul>{items.map((item) => <li key={item.key}><button className="jump" type="button" onClick={async () => {
              const obj = await api(`/v1/kv/${encodeURIComponent(ns)}/item?key=${encodeURIComponent(item.key)}`) as { text: string };
              setKey(item.key); setText(obj.text); setShown(obj.text);
            }}>{item.key}</button> <span className="muted">{item.size}</span></li>)}</ul>
          )}
          {shown ? <pre>{shown}</pre> : null}
        </div>
      </div>
    </section>
  );
}

function CronPage() {
  const [rows, setRows] = useState<Array<{ id: string; intervalSec: number; dailyAt?: string | null; weekdays?: boolean; shell: string | null; command: string[] | null; program: string | null }> | null>(null);
  const [programs, setPrograms] = useState<Program[]>([]);
  const [error, setError] = useState("");
  const [msg, setMsg] = useState("");
  const load = useCallback(() => {
    api("/v1/cron").then((body) => setRows((body as { crons: never }).crons)).catch((err: Error) => setError(err.message));
    api("/v1/programs").then((body) => setPrograms((body as { programs: Program[] }).programs)).catch(() => undefined);
  }, []);
  useEffect(load, [load]);
  if (error) return <p className="err">{error}</p>;
  if (!rows) return <p className="muted">正在读取定时任务。</p>;
  return (
    <section className="panel">
      <p className="muted">每天的时刻按 UTC，比北京时间晚 8 小时。跑起来之后调用方是 cron:名字。</p>
      <form onSubmit={async (ev) => {
        ev.preventDefault();
        const fd = new FormData(ev.currentTarget);
        const dailyAt = String(fd.get("dailyAt") || "").trim();
        const program = String(fd.get("program") || "").trim();
        const shell = String(fd.get("shell") || "").trim();
        const body: Record<string, unknown> = {
          id: String(fd.get("id") || "").trim() || undefined,
          intervalSec: Number(fd.get("intervalSec") || 3600),
        };
        if (program) body.program = program;
        else body.shell = shell;
        if (dailyAt) body.dailyAt = dailyAt;
        body.weekdays = fd.get("weekdays") === "1";
        setMsg("保存中");
        try {
          await api("/v1/cron", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
          setMsg("已保存");
          load();
        } catch (err) { setMsg(err instanceof Error ? err.message : String(err)); }
      }}>
        <Field id="cron-id" label="名字"><input id="cron-id" name="id" placeholder="daily-report" /></Field>
        <Field id="cron-interval" label="间隔（秒）"><input id="cron-interval" name="intervalSec" defaultValue="3600" /></Field>
        <Field id="cron-daily" label="每天 UTC，留空则按间隔"><input id="cron-daily" name="dailyAt" placeholder="09:00" /></Field>
        <p className="row"><input id="cron-weekdays" name="weekdays" type="checkbox" value="1" style={{ width: "auto" }} /><label htmlFor="cron-weekdays">只在工作日（UTC 周一到周五）</label></p>
        <Field id="cron-program" label="程序，留空则用下面的命令">
          <select id="cron-program" name="program" defaultValue="">
            <option value="">不用程序</option>
            {programs.map((item) => <option key={item.name} value={item.name}>{item.name}</option>)}
          </select>
        </Field>
        <Field id="cron-shell" label="命令"><input id="cron-shell" name="shell" placeholder="echo hi" /></Field>
        <p className="actions" style={{ marginTop: 12 }}><button type="submit">保存</button><span className="muted">{msg}</span></p>
      </form>
      <div className="table-wrap">
      <table>
        <thead><tr><th>名字</th><th>何时</th><th>内容</th><th></th></tr></thead>
        <tbody>
          {rows.length === 0 ? <tr><td colSpan={4} className="muted">还没有定时任务。填上面的表就会按间隔或每天跑一次。</td></tr> : rows.map((row) => (
            <tr key={row.id}>
              <td>{row.id}</td>
              <td>{`${row.dailyAt ? `每天 ${row.dailyAt} UTC` : `每 ${row.intervalSec} 秒`}${row.weekdays ? " · 工作日" : ""}`}</td>
              <td>{row.program || row.shell || (row.command ?? []).join(" ")}</td>
              <td><button className="ghost" type="button" onClick={async () => {
                if (!confirm(`删除定时任务 ${row.id}？`)) return;
                await api(`/v1/cron/${encodeURIComponent(row.id)}`, { method: "DELETE" });
                load();
              }}>删除</button></td>
            </tr>
          ))}
        </tbody>
      </table>
      </div>
    </section>
  );
}

function JobTable({ jobs }: { jobs: Job[] }) {
  if (jobs.length === 0) return <p className="muted">还没有任务。<a className="jump" href="#submit">去提交一条</a></p>;
  return (
    <div className="table-wrap">
    <table>
      <thead><tr><th>任务</th><th>调用方</th><th>状态</th><th>次数</th><th>内容</th><th>隔离</th></tr></thead>
      <tbody>
        {jobs.map((job) => (
          <tr key={job.id}>
            <td><a className="jump" href={`#jobs/${job.id}`}>{job.id}</a></td>
            <td>{job.caller || "—"}</td>
            <td className={statusClass(job.status)}>{statusText(job.status)}</td>
            <td>{job.attempt}/{job.maxAttempts}</td>
            <td>{jobLabel(job)}</td>
            <td>{job.isolation === "process" ? "进程" : job.isolation || "—"}</td>
          </tr>
        ))}
      </tbody>
    </table>
    </div>
  );
}

function JobDetail({ id }: { id: string }) {
  const [job, setJob] = useState<Job | null>(null);
  const [log, setLog] = useState("");
  const [result, setResult] = useState("");
  const [attempts, setAttempts] = useState<Attempt[]>([]);
  const [error, setError] = useState("");
  const statusRef = useRef("");
  const load = useCallback(async () => {
    const [body, logBody, resultBody, attemptBody] = await Promise.all([
      api(`/v1/jobs/${encodeURIComponent(id)}`) as Promise<{ job: Job }>,
      api(`/v1/jobs/${encodeURIComponent(id)}/log`) as Promise<{ text: string }>,
      api(`/v1/jobs/${encodeURIComponent(id)}/result`) as Promise<{ text: string }>,
      api(`/v1/jobs/${encodeURIComponent(id)}/attempts`) as Promise<{ attempts: Attempt[] }>,
    ]);
    statusRef.current = body.job.status;
    setJob(body.job);
    setLog(logBody.text || "");
    setResult(resultBody.text || "");
    setAttempts(attemptBody.attempts);
  }, [id]);
  useEffect(() => {
    let alive = true;
    const tick = () => load().catch((err: Error) => { if (alive) setError(err.message); });
    void tick();
    const timer = setInterval(() => {
      if (["succeeded", "failed", "cancelled"].includes(statusRef.current)) return;
      tick();
    }, 2000);
    return () => { alive = false; clearInterval(timer); };
  }, [load]);
  if (error) return <p className="err">{error}</p>;
  if (!job) return <p className="muted">正在读取任务。</p>;
  const lines = log ? log.split("\n").length : 0;
  return (
    <section className="panel">
      <p className={statusClass(job.status)}>{statusText(job.status)} · 第 {job.attempt}/{job.maxAttempts} 次 · 隔离 {job.isolation === "process" ? "进程" : job.isolation || "进程"} · 退出码 {job.exitCode ?? "—"}</p>
      <p>{jobLabel(job)}</p>
      <p className="muted">调用方 {job.caller || "—"}{job.callbackUrl ? ` · 回调 ${job.callbackUrl}` : ""}</p>
      {(job.dependsOn ?? []).length > 0 ? <p>等待 {job.dependsOn!.map((dep) => <a className="jump" key={dep} href={`#jobs/${dep}`}>{dep}</a>)}</p> : null}
      {(job.conflicts ?? []).length > 0 ? <p className="bad">共享数据有冲突：{job.conflicts!.join("、")}</p> : null}
      <p className="muted">租约 {job.lease ? `${job.lease.owner}，${when(job.lease.expiresAt)}到期` : "无"}{job.lastError ? ` · ${job.lastError}` : ""}</p>
      <p className="row">
        <button className="ghost" type="button" onClick={async () => { await api(`/v1/jobs/${encodeURIComponent(id)}/cancel`, { method: "POST" }); await load(); }}>取消</button>
        <button type="button" onClick={async () => {
          const res = await api(`/v1/jobs/${encodeURIComponent(id)}/resubmit`, { method: "POST", headers: { "content-type": "application/json" }, body: "{}" }) as { job: Job };
          location.hash = `jobs/${res.job.id}`;
        }}>重提</button>
      </p>
      <h3>尝试</h3>
      <table>
        <thead><tr><th>次数</th><th>结果</th><th>退出码</th><th>错误</th><th>时间</th></tr></thead>
        <tbody>
          {attempts.length === 0 ? <tr><td colSpan={5} className="muted">还没有完成过的尝试。</td></tr> : attempts.map((row) => (
            <tr key={row.attempt}><td>{row.attempt}</td><td className={statusClass(row.status)}>{statusText(row.status)}</td><td>{row.exitCode ?? "—"}</td><td>{row.error || "—"}</td><td>{when(row.at)}</td></tr>
          ))}
        </tbody>
      </table>
      <h3>日志</h3>
      <p className="muted">{lines} 行 · {new TextEncoder().encode(log).length} 字节。日志是这一轮的标准输出和标准错误。</p>
      <pre>{log || "暂无"}</pre>
      <h3>结果</h3>
      <pre>{result || "暂无"}</pre>
    </section>
  );
}
