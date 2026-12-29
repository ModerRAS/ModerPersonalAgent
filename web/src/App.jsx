import { useEffect, useState } from "react";

function readCookie(name) {
  const found = document.cookie
    .split(";")
    .map((item) => item.trim())
    .find((item) => item.startsWith(name + "="));
  return found ? decodeURIComponent(found.slice(name.length + 1)) : "";
}

function messageText(content) {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  return content
    .map((part) => {
      if (part?.type === "text" && typeof part.text === "string") return part.text;
      if (part?.type === "tool_result" && Array.isArray(part.content)) return messageText(part.content);
      if (part?.type === "tool_call") return `[tool ${part.name}]`;
      if (part?.type === "artifact_ref") return `[artifact ${part.artifact_id}]`;
      if (part?.type === "json" && part.value !== undefined) return JSON.stringify(part.value);
      return "";
    })
    .filter(Boolean)
    .join("\n");
}

const VIEWS = [
  ["work", "工作台"],
  ["artifacts", "产物"],
  ["secrets", "密钥"],
  ["audit", "审计"],
];

export function App() {
  const [csrf, setCsrf] = useState(readCookie("pa_csrf"));
  const [session, setSession] = useState(null);
  const [mode, setMode] = useState(null);
  const [password, setPassword] = useState("");
  const [error, setError] = useState("");
  const [agents, setAgents] = useState([]);
  const [name, setName] = useState("");
  const [prompt, setPrompt] = useState("只根据用户消息回答。");
  const [agentId, setAgentId] = useState("");
  const [threadId, setThreadId] = useState("");
  const [threads, setThreads] = useState([]);
  const [runs, setRuns] = useState([]);
  const [message, setMessage] = useState("");
  const [messages, setMessages] = useState([]);
  const [approvals, setApprovals] = useState([]);
  const [view, setView] = useState("work");
  const [artifacts, setArtifacts] = useState([]);
  const [artifactId, setArtifactId] = useState("");
  const [granteeId, setGranteeId] = useState("");
  const [secrets, setSecrets] = useState([]);
  const [secretName, setSecretName] = useState("");
  const [secretPurpose, setSecretPurpose] = useState("model");
  const [audits, setAudits] = useState([]);
  const [auditAction, setAuditAction] = useState("");
  const [auditResource, setAuditResource] = useState("");

  async function rawApi(method, path, body) {
    const headers = {};
    if (body !== undefined) headers["content-type"] = "application/json";
    if (csrf && method !== "GET") headers["x-csrf-token"] = csrf;
    const response = await fetch(path, {
      method,
      headers,
      credentials: "same-origin",
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await response.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : null;
    } catch {
      data = { raw: text };
    }
    if (!response.ok) {
      const error = new Error(data && data.error ? data.error.message : `请求失败 ${response.status}`);
      error.status = response.status;
      throw error;
    }
    return data;
  }

  async function api(method, path, body) {
    if (mode !== "v2") return rawApi(method, path, body);
    if (method === "GET" && path === "/api/v1/agents") {
      const agents = [];
      let cursor = "";
      do {
        const query = new URLSearchParams({ limit: "200" });
        if (cursor) query.set("cursor", cursor);
        const page = await rawApi("GET", `/v2/agents?${query}`);
        agents.push(...(page?.agents || []));
        cursor = page?.next_cursor || "";
      } while (cursor);
      return agents;
    }
    if (method === "GET" && path === "/api/v1/approvals?status=pending") {
      const approvals = [];
      let cursor = "";
      do {
        const query = new URLSearchParams({ status: "pending", limit: "200" });
        if (cursor) query.set("cursor", cursor);
        const page = await rawApi("GET", `/v2/approvals?${query}`);
        approvals.push(
          ...(page?.approvals || []).map((approval) => ({
            ...approval,
            action_description: approval.tool_name || approval.tool_call_id || approval.id,
          })),
        );
        cursor = page?.next_cursor || "";
      } while (cursor);
      return approvals;
    }
    if (method === "POST" && path === "/api/v1/agents") {
      return rawApi("POST", "/v2/agents", { name: body.name });
    }
    if (method === "POST" && path === "/api/v1/threads") {
      return rawApi("POST", "/v2/threads", { owner_agent_id: body.agent_id });
    }
    if (method === "POST" && /^\/api\/v1\/threads\/[^/]+\/messages$/.test(path)) {
      return rawApi("POST", path.replace("/api/v1/", "/v2/"), { text: body.content });
    }
    if (method === "GET" && /^\/api\/v1\/threads\/[^/]+\/messages$/.test(path)) {
      const v2Path = path.replace("/api/v1/", "/v2/");
      const messages = [];
      let after = null;
      do {
        const query = new URLSearchParams({ limit: "200" });
        if (after !== null) query.set("after_seq", String(after));
        const page = await rawApi("GET", `${v2Path}?${query}`);
        messages.push(...(page?.messages || []));
        after = page?.next_after_seq ?? null;
      } while (after !== null);
      return messages.map((item) => ({ ...item, content: messageText(item.content) }));
    }
    if (method === "POST" && /^\/api\/v1\/approvals\/[^/]+\/decide$/.test(path)) {
      return rawApi("POST", path.replace("/api/v1/", "/v2/"), {
        approve: body.decision === "approve",
        decided_by: session?.operator || "web-operator",
      });
    }
    return rawApi(method, path.replace(/^\/api\/v1/, "/v2"), body);
  }

  async function fetchV2Threads(ownerId) {
    const rows = [];
    let cursor = "";
    do {
      const query = new URLSearchParams({ owner_agent_id: ownerId, limit: "200" });
      if (cursor) query.set("cursor", cursor);
      const page = await rawApi("GET", `/v2/threads?${query}`);
      rows.push(...(page?.threads || []));
      cursor = page?.next_cursor || "";
    } while (cursor);
    return rows;
  }

  async function fetchV2ThreadRuns(id) {
    const rows = [];
    let cursor = "";
    do {
      const query = new URLSearchParams({ limit: "200" });
      if (cursor) query.set("cursor", cursor);
      const page = await rawApi("GET", `/v2/threads/${id}/runs?${query}`);
      rows.push(...(page?.runs || []));
      cursor = page?.next_cursor || "";
    } while (cursor);
    return rows;
  }

  async function refresh(currentCsrf = csrf) {
    const nextAgents = await api("GET", "/api/v1/agents");
    setAgents(nextAgents);
    setAgentId((current) => current || nextAgents[0]?.id || "");
    const pending = await api("GET", "/api/v1/approvals?status=pending");
    setApprovals(pending);
    return currentCsrf;
  }

  async function loadArtifacts(id = agentId) {
    if (!id) {
      setArtifacts([]);
      return;
    }
    const rows = await api("GET", `/api/v1/agents/${id}/artifacts`);
    setArtifacts(rows);
    setArtifactId((current) => current || rows[0]?.id || "");
  }

  async function loadSecrets() {
    setSecrets(await api("GET", "/api/v1/secrets"));
  }

  async function loadAudits() {
    const params = new URLSearchParams();
    if (auditAction) params.set("action", auditAction);
    if (auditResource) params.set("resource_type", auditResource);
    const query = params.toString();
    setAudits(await api("GET", `/api/v1/audit-logs${query ? `?${query}` : ""}`));
  }

  useEffect(() => {
    let active = true;
    fetch("/healthz", { credentials: "same-origin" })
      .then(async (response) => (response.ok ? response.json() : null))
      .then((health) => {
        if (active) setMode(health?.runtime === "v2" ? "v2" : "v1");
      })
      .catch(() => {
        if (active) setMode("v1");
      });
    return () => {
      active = false;
    };
  }, []);

  useEffect(() => {
    if (!mode) return;
    api("GET", "/api/v1/session")
      .then(async (value) => {
        setSession(value);
        if (!value.auth_required || value.authenticated) await refresh();
      })
      .catch((err) => {
        if (err.status === 401) {
          setSession({ auth_required: true, authenticated: false });
        } else {
          setError(err.message);
        }
      });
  }, [mode]);

  useEffect(() => {
    if (!threadId) {
      setMessages([]);
      return;
    }
    api("GET", `/api/v1/threads/${threadId}/messages`)
      .then(setMessages)
      .catch((err) => setError(err.message));
  }, [threadId, mode]);

  useEffect(() => {
    if (
      mode !== "v2" ||
      !session ||
      (session.auth_required && !session.authenticated)
    ) {
      setThreads([]);
      return;
    }
    if (!agentId) {
      setThreads([]);
      setThreadId("");
      return;
    }
    let active = true;
    fetchV2Threads(agentId)
      .then((rows) => {
        if (!active) return;
        setThreads(rows);
        setThreadId((current) =>
          rows.some((thread) => thread.id === current) ? current : rows.at(-1)?.id || "",
        );
      })
      .catch((err) => {
        if (active) setError(err.message);
      });
    return () => {
      active = false;
    };
  }, [mode, session, agentId]);

  useEffect(() => {
    if (
      mode !== "v2" ||
      !threadId ||
      !session ||
      (session.auth_required && !session.authenticated)
    ) {
      setRuns([]);
      return;
    }
    let active = true;
    fetchV2ThreadRuns(threadId)
      .then((rows) => {
        if (active) setRuns(rows);
      })
      .catch((err) => {
        if (active) setError(err.message);
      });
    return () => {
      active = false;
    };
  }, [mode, threadId, session]);

  useEffect(() => {
    if (mode !== "v1" || !session || (session.auth_required && !session.authenticated)) return;
    if (view === "artifacts") {
      loadArtifacts().catch((err) => setError(err.message));
    } else if (view === "secrets") {
      loadSecrets().catch((err) => setError(err.message));
    } else if (view === "audit") {
      loadAudits().catch((err) => setError(err.message));
    }
  }, [view, agentId, session, mode]);

  useEffect(() => {
    if (mode !== "v2" || !threadId || !session || (session.auth_required && !session.authenticated)) return;
    let active = true;
    const poll = async () => {
      try {
        const nextMessages = await api("GET", `/api/v1/threads/${threadId}/messages`);
        if (active) setMessages(nextMessages);
      } catch {
        // A later poll retries transient Engine or network failures.
      }
      try {
        const nextRuns = await fetchV2ThreadRuns(threadId);
        if (active) setRuns(nextRuns);
      } catch {
        // A later poll retries transient Engine or network failures.
      }
      try {
        const pending = await api("GET", "/api/v1/approvals?status=pending");
        if (active) setApprovals(pending);
      } catch {
        // A later poll retries transient Engine or network failures.
      }
    };
    const timer = setInterval(poll, 1500);
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, [mode, threadId, session]);

  async function login(event) {
    event.preventDefault();
    setError("");
    try {
      const result = await api("POST", "/api/v1/session", { password });
      setPassword("");
      const token = result.csrf_token || readCookie("pa_csrf");
      setCsrf(token);
      const value = await api("GET", "/api/v1/session");
      setSession(value);
      await refresh(token);
    } catch (err) {
      setError(err.message);
    }
  }

  async function logout() {
    await api("DELETE", "/api/v1/session");
    setCsrf("");
    setThreadId("");
    setThreads([]);
    setRuns([]);
    setSession({ auth_required: true, authenticated: false });
  }

  async function decide(approval, decision) {
    setError("");
    try {
      await api("POST", `/api/v1/approvals/${approval.id}/decide`, {
        decision,
        payload_hash: approval.payload_hash,
        reason: decision === "approve" ? "界面批准" : "界面拒绝",
      });
      setApprovals(await api("GET", "/api/v1/approvals?status=pending"));
      if (threadId) setMessages(await api("GET", `/api/v1/threads/${threadId}/messages`));
    } catch (err) {
      setError(err.message);
    }
  }

  const signedIn = mode && session && (!session.auth_required || session.authenticated);
  const visibleViews = mode === "v2" ? VIEWS.filter(([id]) => id === "work") : VIEWS;

  return (
    <>
      <header>
        <div className="brand">
          <h1>Personal Agent</h1>
          {mode === "v2" ? (
            <p className="operator-boundary">单操作员模式 · 单一密码/Token 拥有全部权限</p>
          ) : null}
        </div>
        {signedIn ? (
          <nav>
            {visibleViews.map(([id, label]) => (
              <button
                key={id}
                type="button"
                className={view === id ? "" : "secondary"}
                onClick={() => setView(id)}
              >
                {label}
              </button>
            ))}
            {session?.auth_required ? (
              <button className="secondary" type="button" onClick={logout}>
                退出
              </button>
            ) : null}
          </nav>
        ) : null}
      </header>
      {!mode ? (
        <section className="login">
          <p>正在连接…</p>
        </section>
      ) : !signedIn ? (
        <section className="login">
          <h2>登录</h2>
          <form onSubmit={login}>
            <label>
              密码
              <input
                type="password"
                autoComplete="current-password"
                value={password}
                onChange={(event) => setPassword(event.target.value)}
                required
              />
            </label>
            <button type="submit">登录</button>
          </form>
          <p className="error" role="alert">{error}</p>
        </section>
      ) : (
        <main>
          {view === "work" ? (
            <>
              <section className="card">
                <h2>Agent</h2>
                <form
                  onSubmit={async (event) => {
                    event.preventDefault();
                    setError("");
                    try {
                      const created = await api("POST", "/api/v1/agents", {
                        name,
                        system_prompt: prompt,
                      });
                      setName("");
                      await refresh();
                      if (created?.id) setAgentId(created.id);
                    } catch (err) {
                      setError(err.message);
                    }
                  }}
                >
                  <label>名称 <input value={name} onChange={(event) => setName(event.target.value)} required /></label>
                  {mode === "v2" ? (
                    <p className="muted">V2 当前使用服务端配置的系统提示。</p>
                  ) : (
                    <label>系统提示 <input value={prompt} onChange={(event) => setPrompt(event.target.value)} /></label>
                  )}
                  <button type="submit">创建</button>
                </form>
                <ul>
                  {agents.map((agent) => (
                    <li key={agent.id}>{agent.name} · {agent.status}</li>
                  ))}
                </ul>
              </section>
              <section className="card">
                <h2>对话</h2>
                <div className="row">
                  <label>
                    Agent
                    <select
                      value={agentId}
                      onChange={(event) => {
                        setAgentId(event.target.value);
                        setThreadId("");
                        setMessages([]);
                        setRuns([]);
                      }}
                    >
                      {agents.map((agent) => (
                        <option key={agent.id} value={agent.id}>{agent.name}</option>
                      ))}
                    </select>
                  </label>
                  <button
                    type="button"
                    onClick={async () => {
                      setError("");
                      try {
                        const thread = await api("POST", "/api/v1/threads", { agent_id: agentId });
                        setThreadId(thread.id);
                        setMessages([]);
                        setRuns([]);
                        setThreads((current) => [thread, ...current.filter((item) => item.id !== thread.id)]);
                      } catch (err) {
                        setError(err.message);
                      }
                    }}
                  >
                    新对话
                  </button>
                  {mode === "v2" ? (
                    <label>
                      已有对话
                      <select value={threadId} onChange={(event) => setThreadId(event.target.value)}>
                        <option value="">选择对话</option>
                        {threads.map((thread) => (
                          <option key={thread.id} value={thread.id}>
                            {thread.id.slice(0, 8)} · {thread.purpose || "对话"}
                          </option>
                        ))}
                      </select>
                    </label>
                  ) : null}
                </div>
                <label>
                  消息
                  <textarea rows={3} value={message} onChange={(event) => setMessage(event.target.value)} />
                </label>
                <button
                  type="button"
                  onClick={async () => {
                    setError("");
                    try {
                      if (!threadId) throw new Error("先创建对话");
                      await api("POST", `/api/v1/threads/${threadId}/messages`, { content: message });
                      setMessage("");
                      setMessages(await api("GET", `/api/v1/threads/${threadId}/messages`));
                      setApprovals(await api("GET", "/api/v1/approvals?status=pending"));
                    } catch (err) {
                      setError(err.message);
                    }
                  }}
                >
                  发送
                </button>
                <p className="muted">{threadId ? `对话 ${threadId}` : ""}</p>
                {mode === "v2" && threadId ? (
                  <div>
                    <p className="muted">最近运行</p>
                    {runs.length === 0 ? <p className="muted">还没有运行</p> : (
                      <ul>
                        {[...runs].reverse().slice(0, 5).map((run) => (
                          <li key={run.id}>
                            {run.id.slice(0, 8)} · {run.status}
                            {run.terminal_reason ? ` · ${run.terminal_reason}` : ""}
                          </li>
                        ))}
                      </ul>
                    )}
                  </div>
                ) : null}
                <div>
                  {messages.map((item) => (
                    <pre key={item.id}>{item.role}： {item.content}</pre>
                  ))}
                </div>
              </section>
              <section className="card">
                <h2>审批</h2>
                <ul>
                  {approvals.length === 0 ? <li>没有等待中的审批</li> : null}
                  {approvals.map((approval) => (
                    <li key={approval.id}>
                      {approval.action_description || approval.tool_name || "审批"} · {approval.status}{" "}
                      <button type="button" onClick={() => decide(approval, "approve")}>批准</button>{" "}
                      <button className="secondary" type="button" onClick={() => decide(approval, "reject")}>拒绝</button>
                    </li>
                  ))}
                </ul>
              </section>
            </>
          ) : null}
          {view === "artifacts" ? (
            <section className="card">
              <h2>产物</h2>
              <p className="muted">共享只增加一条归属，不复制文件。</p>
              <div className="row">
                <label>
                  来源 Agent
                  <select
                    value={agentId}
                    onChange={(event) => {
                      setAgentId(event.target.value);
                      setArtifactId("");
                    }}
                  >
                    {agents.map((agent) => (
                      <option key={agent.id} value={agent.id}>{agent.name}</option>
                    ))}
                  </select>
                </label>
                <button type="button" className="secondary" onClick={() => loadArtifacts().catch((err) => setError(err.message))}>
                  刷新
                </button>
              </div>
              <ul>
                {artifacts.length === 0 ? <li>这个 Agent 还没有产物</li> : null}
                {artifacts.map((item) => (
                  <li key={`${item.id}-${item.relation_type}`}>
                    {item.filename} · {item.relation_type} · {item.content_hash.slice(0, 12)}
                  </li>
                ))}
              </ul>
              <form
                onSubmit={async (event) => {
                  event.preventDefault();
                  setError("");
                  try {
                    if (!artifactId || !granteeId) throw new Error("选择产物和目标 Agent");
                    await api("POST", `/api/v1/artifacts/${artifactId}/shares`, {
                      grantee_agent_id: granteeId,
                    });
                    await loadArtifacts(granteeId);
                    setAgentId(granteeId);
                  } catch (err) {
                    setError(err.message);
                  }
                }}
              >
                <label>
                  产物
                  <select value={artifactId} onChange={(event) => setArtifactId(event.target.value)}>
                    <option value="">选择</option>
                    {artifacts.map((item) => (
                      <option key={item.id} value={item.id}>{item.filename}</option>
                    ))}
                  </select>
                </label>
                <label>
                  共享给
                  <select value={granteeId} onChange={(event) => setGranteeId(event.target.value)}>
                    <option value="">选择</option>
                    {agents.filter((agent) => agent.id !== agentId).map((agent) => (
                      <option key={agent.id} value={agent.id}>{agent.name}</option>
                    ))}
                  </select>
                </label>
                <button type="submit">共享</button>
              </form>
            </section>
          ) : null}
          {view === "secrets" ? (
            <section className="card">
              <h2>密钥引用</h2>
              <p className="muted">只登记环境变量名。不要在这里填写密钥本身。</p>
              <form
                onSubmit={async (event) => {
                  event.preventDefault();
                  setError("");
                  try {
                    await api("POST", "/api/v1/secrets", {
                      name: secretName,
                      purpose: secretPurpose,
                    });
                    setSecretName("");
                    await loadSecrets();
                  } catch (err) {
                    setError(err.message);
                  }
                }}
              >
                <label>
                  环境变量名
                  <input
                    value={secretName}
                    autoComplete="off"
                    onChange={(event) => setSecretName(event.target.value)}
                    required
                  />
                </label>
                <label>
                  用途
                  <select value={secretPurpose} onChange={(event) => setSecretPurpose(event.target.value)}>
                    <option value="model">model</option>
                    <option value="webhook">webhook</option>
                    <option value="http">http</option>
                    <option value="operator">operator</option>
                    <option value="master">master</option>
                    <option value="other">other</option>
                  </select>
                </label>
                <button type="submit">登记</button>
              </form>
              <ul>
                {secrets.length === 0 ? <li>还没有登记</li> : null}
                {secrets.map((item) => (
                  <li key={item.id}>{item.name} · {item.purpose}</li>
                ))}
              </ul>
            </section>
          ) : null}
          {view === "audit" ? (
            <section className="card">
              <h2>审计</h2>
              <form
                onSubmit={(event) => {
                  event.preventDefault();
                  loadAudits().catch((err) => setError(err.message));
                }}
              >
                <label>
                  动作
                  <input value={auditAction} onChange={(event) => setAuditAction(event.target.value)} />
                </label>
                <label>
                  资源类型
                  <input value={auditResource} onChange={(event) => setAuditResource(event.target.value)} />
                </label>
                <button type="submit">查询</button>
              </form>
              <ul>
                {audits.length === 0 ? <li>没有匹配的审计</li> : null}
                {audits.map((item) => (
                  <li key={item.id}>
                    {item.action} · {item.resource_type} · {item.actor_id}
                  </li>
                ))}
              </ul>
            </section>
          ) : null}
          <p className="error" role="alert">{error}</p>
        </main>
      )}
    </>
  );
}
