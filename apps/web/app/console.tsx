"use client";

import { useCallback, useEffect, useState } from "react";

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

function statusClass(status: string) {
  if (status === "succeeded") return "ok";
  if (status === "failed" || status === "cancelled") return "bad";
  if (status === "running") return "run";
  return "wait";
}

export function Console() {
  const [hash, setHash] = useState("overview");
  const [meta, setMeta] = useState("连接中");
  useEffect(() => {
    const read = () => setHash(location.hash.replace(/^#/, "") || "overview");
    read();
    window.addEventListener("hashchange", read);
    api("/health").then((body) => {
      const health = body as { isolation?: string; bucket?: string; endpoint?: string };
      setMeta(`${health.isolation ?? "process"} · ${health.bucket ?? ""} · ${health.endpoint ?? ""}`);
    }).catch(() => setMeta("连不上接口"));
    const timer = setInterval(read, 4000);
    return () => { window.removeEventListener("hashchange", read); clearInterval(timer); };
  }, []);
  const [page, arg] = hash.split("/");
  const title = NAV.find((item) => item[0] === page)?.[1] ?? "总览";
  return (
    <div className="app">
      <aside>
        <img className="logo" src="/stardust-logo.jpg" alt="荒原星球上的小观测站，服务器、终端和天线发着青色的光" />
        <h1 className="brand">星际尘埃</h1>
        <p className="brand-note">任务在 s3dfs 里排队。worker 领走租约，fork 一个进程来跑。</p>
        <nav>
          {NAV.map(([id, label]) => (
            <button key={id} className={page === id ? "active" : ""} type="button" onClick={() => { location.hash = id; }}>
              {label}
            </button>
          ))}
        </nav>
      </aside>
      <main>
        <header className="top">
          <h2>{arg && page === "jobs" ? arg : arg && page === "programs" ? arg : title}</h2>
          <div className="meta">{meta}</div>
        </header>
        <View page={page ?? "overview"} arg={arg} />
      </main>
    </div>
  );
}

function View({ page, arg }: { page: string; arg?: string }) {
  if (page === "programs" && arg) return <ProgramDetail name={arg} />;
  if (page === "programs") return <Programs />;
  if (page === "jobs" && arg) return <JobDetail id={arg} />;
  if (page === "jobs") return <Jobs />;
  if (page === "submit") return <Submit />;
  if (page === "workers") return <Workers />;
  if (page === "data") return <DataPage />;
  if (page === "kv") return <KvPage />;
  return <Overview />;
}

function Overview() {
  const [body, setBody] = useState<{ counts: Record<string, number>; workers: { alive: number; total: number }; programs: number; recent: Job[] } | null>(null);
  const [error, setError] = useState("");
  const load = useCallback(() => {
    api("/v1/overview").then((value) => setBody(value as never)).catch((err: Error) => setError(err.message));
  }, []);
  useEffect(load, [load]);
  if (error) return <p className="err">{error}</p>;
  if (!body) return <p className="muted">正在读取总览。</p>;
  const cards = [
    [body.counts.queued, "排队", "wait"],
    [body.counts.running, "运行", "run"],
    [body.counts.succeeded, "成功", "ok"],
    [body.counts.failed, "失败", "bad"],
    [`${body.workers.alive}/${body.workers.total}`, "节点", ""],
  ] as const;
  return (
    <>
      <div className="cards">
        {cards.map(([n, label, cls]) => (
          <div className="card" key={label}><div className={`n ${cls}`}>{n ?? 0}</div><div className="l">{label}</div></div>
        ))}
      </div>
      <section className="panel">
        <p className="muted">程序 {body.programs} 个。下面是最近的任务。</p>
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
            {rows.length === 0 ? <tr><td colSpan={5} className="muted">还没有程序。下面可以登记一个，或等示例 neo 写入桶。</td></tr> : rows.map((p) => (
              <tr key={p.name}>
                <td><button className="jump" type="button" onClick={() => { location.hash = `programs/${p.name}`; }}>{p.name}</button></td>
                <td>{p.kind}</td><td>{p.runtime}</td><td>{p.current}</td><td>{(p.args || []).join(" ")}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </section>
      <section className="panel" style={{ marginTop: 12 }}>
        <h3>登记程序</h3>
        <p className="muted">脚本直接贴在下面。二进制用 base64。登记后任何节点都会拉到本地缓存再 fork。</p>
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
            <div><label>名字</label><input name="name" required /></div>
            <div><label>版本</label><input name="version" defaultValue="1.0.0" required /></div>
          </div>
          <div className="split">
            <div><label>类型</label><select name="kind"><option value="program">program</option><option value="agent">agent</option></select></div>
            <div><label>运行时</label><select name="runtime"><option>shell</option><option>node</option><option>python</option><option>binary</option></select></div>
          </div>
          <label>入口文件名</label><input name="entry" defaultValue="run.sh" />
          <label>默认参数，空格分开</label><input name="args" placeholder="dag run show_time" />
          <label>程序文本</label><textarea name="artifactText" defaultValue={"#!/bin/sh\necho 星际尘埃\n"} />
          <label>配置</label><textarea name="configText" />
          <p className="row" style={{ marginTop: 12 }}><button type="submit">登记</button><span className="muted">{msg}</span></p>
        </form>
      </section>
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
      <p><button className="jump" type="button" onClick={() => { location.hash = "submit"; }}>用它提交任务</button></p>
    </section>
  );
}

const JOB_PAGE = 50;

function Jobs() {
  const [status, setStatus] = useState("");
  const [program, setProgram] = useState("");
  const [applied, setApplied] = useState({ status: "", program: "" });
  const [jobs, setJobs] = useState<Job[] | null>(null);
  const [error, setError] = useState("");
  const [cursors, setCursors] = useState<Array<string | null>>([null]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const load = useCallback(async (st: string, prog: string, history: Array<string | null>) => {
    const q = new URLSearchParams();
    if (st) q.set("status", st);
    if (prog) q.set("program", prog);
    q.set("limit", String(JOB_PAGE));
    const cursor = history[history.length - 1] ?? null;
    if (cursor) q.set("cursor", cursor);
    setLoading(true);
    try {
      const body = await api(`/v1/jobs?${q.toString()}`) as { jobs: Job[]; nextCursor: string | null };
      setJobs(body.jobs);
      setNextCursor(body.nextCursor);
      setCursors(history);
      setApplied({ status: st, program: prog });
      setError("");
    } finally {
      setLoading(false);
    }
  }, []);
  useEffect(() => { load("", "", [null]).catch((err: Error) => setError(err.message)); }, [load]);
  const page = cursors.length;
  if (error) return <p className="err">{error}</p>;
  return (
    <section className="panel">
      <div className="row">
        <label>状态</label>
        <select value={status} onChange={(ev) => setStatus(ev.target.value)}>
          <option value="">全部</option>
          {["queued", "running", "succeeded", "failed", "cancelled"].map((s) => <option key={s}>{s}</option>)}
        </select>
        <label>程序</label>
        <input style={{ maxWidth: 180 }} value={program} onChange={(ev) => setProgram(ev.target.value)} />
        <button className="ghost" type="button" disabled={loading} onClick={() => load(status, program.trim(), [null]).catch((err: Error) => setError(err.message))}>筛选</button>
      </div>
      {jobs ? <JobTable jobs={jobs} /> : <p className="muted">正在读取任务。</p>}
      <div className="row pager">
        <button className="ghost" type="button" disabled={loading || page <= 1} onClick={() => load(applied.status, applied.program, cursors.slice(0, -1)).catch((err: Error) => setError(err.message))}>上一页</button>
        <span className="muted">第 {page} 页{jobs ? ` · ${jobs.length} 条` : ""}</span>
        <button className="ghost" type="button" disabled={loading || !nextCursor} onClick={() => load(applied.status, applied.program, [...cursors, nextCursor]).catch((err: Error) => setError(err.message))}>下一页</button>
      </div>
    </section>
  );
}

function Submit() {
  const [programs, setPrograms] = useState<Program[] | null>(null);
  const [mode, setMode] = useState<"program" | "command">("program");
  const [program, setProgram] = useState("");
  const [version, setVersion] = useState("");
  const [base, setBase] = useState("");
  const [model, setModel] = useState("");
  const [apiKey, setApiKey] = useState("");
  const [hint, setHint] = useState("从已登记的配置带出。占位符不会当成密钥。");
  const [msg, setMsg] = useState("");
  useEffect(() => {
    api("/v1/programs").then((body) => {
      const list = (body as { programs: Program[] }).programs;
      setPrograms(list);
      const initial = list.some((item) => item.name === "neo") ? "neo" : (list[0]?.name ?? "");
      setProgram(initial);
    }).catch((err: Error) => setMsg(err.message));
  }, []);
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
        const key = String(fd.get("idempotencyKey") || `ui-${Date.now().toString(36)}`);
        const body: Record<string, unknown> = { idempotencyKey: key, timeoutSec: Number(fd.get("timeoutSec") || 120), maxAttempts: 1 };
        if (mode === "command") {
          const command = String(fd.get("command") || "").split(/\s+/).filter(Boolean);
          if (command.length) body.command = command;
          else body.shell = fd.get("shell");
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
        {mode === "program" ? (
          <div>
            <label>程序</label>
            <select value={program} onChange={(ev) => setProgram(ev.target.value)}>
              {programs.length === 0 ? <option value="">还没有程序</option> : programs.map((p) => (
                <option key={p.name} value={p.name}>{p.name} · {(p.args || []).join(" ")}</option>
              ))}
            </select>
            <label>版本，留空用当前版本</label>
            <input value={version} onChange={(ev) => setVersion(ev.target.value)} />
            <label>参数 / 提示词</label>
            <textarea name="prompt" placeholder="查看上海的天气" />
            <p className="muted">整段作为一个参数。留空则用程序自己的默认参数，例如 neo 的 dag run show_time。</p>
            <div className="split">
              <div><label>LLM 地址</label><input value={base} placeholder="https://api.deepseek.com/v1" onChange={(ev) => setBase(ev.target.value)} /></div>
              <div><label>模型</label><input value={model} placeholder="deepseek-chat" onChange={(ev) => setModel(ev.target.value)} /></div>
            </div>
            <label>API key</label>
            <input type="password" autoComplete="off" value={apiKey} onChange={(ev) => setApiKey(ev.target.value)} />
            <p className="muted">{hint}</p>
          </div>
        ) : (
          <div>
            <label>shell</label>
            <textarea name="shell" defaultValue="echo 星际尘埃" />
            <p className="muted">shell 走 /bin/sh -c。要直接 exec，把命令写进 command，用空格分开。</p>
            <label>command</label>
            <input name="command" />
          </div>
        )}
        <label>幂等键</label><input name="idempotencyKey" />
        <label>超时（秒）</label><input name="timeoutSec" defaultValue="120" />
        <p className="row" style={{ marginTop: 12 }}><button type="submit">提交</button><span className="muted">{msg}</span></p>
      </form>
    </section>
  );
}

function Workers() {
  const [rows, setRows] = useState<Array<{ id: string; hostname: string; stale: boolean; seenAt: string; currentJob: string | null }> | null>(null);
  const [error, setError] = useState("");
  useEffect(() => {
    api("/v1/workers").then((body) => setRows((body as { workers: never }).workers)).catch((err: Error) => setError(err.message));
  }, []);
  if (error) return <p className="err">{error}</p>;
  if (!rows) return <p className="muted">正在读取节点。</p>;
  return (
    <section className="panel">
      <table>
        <thead><tr><th>节点</th><th>主机</th><th>状态</th><th>心跳</th><th>当前任务</th><th>隔离</th></tr></thead>
        <tbody>
          {rows.length === 0 ? <tr><td colSpan={6} className="muted">还没有心跳。pnpm dev 起来后这里会出现本机 worker。</td></tr> : rows.map((w) => (
            <tr key={w.id}><td>{w.id}</td><td>{w.hostname}</td><td className={w.stale ? "bad" : "ok"}>{w.stale ? "超时" : "在线"}</td><td>{w.seenAt}</td><td>{w.currentJob || "—"}</td><td>process</td></tr>
          ))}
        </tbody>
      </table>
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
      <div className="row">
        <label>前缀</label>
        <input style={{ maxWidth: 280 }} value={prefix} onChange={(ev) => setPrefix(ev.target.value)} />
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
          <label>namespace</label><input value={ns} onChange={(ev) => setNs(ev.target.value)} />
          <label>key</label><input value={key} onChange={(ev) => setKey(ev.target.value)} />
          <label>值</label><textarea value={text} onChange={(ev) => setText(ev.target.value)} />
          <p className="row" style={{ marginTop: 12 }}>
            <button type="submit">写入</button>
            <button className="ghost" type="button" onClick={async () => {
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

function JobTable({ jobs }: { jobs: Job[] }) {
  return (
    <table>
      <thead><tr><th>任务</th><th>状态</th><th>次数</th><th>内容</th><th>隔离</th></tr></thead>
      <tbody>
        {jobs.length === 0 ? <tr><td colSpan={5} className="muted">还没有任务。</td></tr> : jobs.map((job) => (
          <tr key={job.id}>
            <td><button className="jump" type="button" onClick={() => { location.hash = `jobs/${job.id}`; }}>{job.id}</button></td>
            <td className={statusClass(job.status)}>{job.status}</td>
            <td>{job.attempt}/{job.maxAttempts}</td>
            <td>{jobLabel(job)}</td>
            <td>{job.isolation || "—"}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function JobDetail({ id }: { id: string }) {
  const [job, setJob] = useState<Job | null>(null);
  const [log, setLog] = useState("");
  const [result, setResult] = useState("");
  const [attempts, setAttempts] = useState<Attempt[]>([]);
  const [error, setError] = useState("");
  const load = useCallback(async () => {
    const [body, logBody, resultBody, attemptBody] = await Promise.all([
      api(`/v1/jobs/${encodeURIComponent(id)}`) as Promise<{ job: Job }>,
      api(`/v1/jobs/${encodeURIComponent(id)}/log`) as Promise<{ text: string }>,
      api(`/v1/jobs/${encodeURIComponent(id)}/result`) as Promise<{ text: string }>,
      api(`/v1/jobs/${encodeURIComponent(id)}/attempts`) as Promise<{ attempts: Attempt[] }>,
    ]);
    setJob(body.job);
    setLog(logBody.text || "");
    setResult(resultBody.text || "");
    setAttempts(attemptBody.attempts);
  }, [id]);
  useEffect(() => { load().catch((err: Error) => setError(err.message)); }, [load]);
  if (error) return <p className="err">{error}</p>;
  if (!job) return <p className="muted">正在读取任务。</p>;
  const lines = log ? log.split("\n").length : 0;
  return (
    <section className="panel">
      <p className={statusClass(job.status)}>{job.status} · 第 {job.attempt}/{job.maxAttempts} 次 · 隔离 {job.isolation || "process"} · 退出码 {job.exitCode ?? "—"}</p>
      <p>{jobLabel(job)}</p>
      <p className="muted">租约 {job.lease ? `${job.lease.owner} 到 ${job.lease.expiresAt}` : "无"}{job.lastError ? ` · ${job.lastError}` : ""}</p>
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
            <tr key={row.attempt}><td>{row.attempt}</td><td className={statusClass(row.status)}>{row.status}</td><td>{row.exitCode ?? "—"}</td><td>{row.error || "—"}</td><td>{row.at}</td></tr>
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
