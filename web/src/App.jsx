import { useEffect, useState } from "react";

function readCookie(name) {
  const found = document.cookie
    .split(";")
    .map((item) => item.trim())
    .find((item) => item.startsWith(name + "="));
  return found ? decodeURIComponent(found.slice(name.length + 1)) : "";
}

export function App() {
  const [csrf, setCsrf] = useState(readCookie("pa_csrf"));
  const [session, setSession] = useState(null);
  const [password, setPassword] = useState("");
  const [error, setError] = useState("");
  const [agents, setAgents] = useState([]);
  const [name, setName] = useState("");
  const [prompt, setPrompt] = useState("只根据用户消息回答。");
  const [agentId, setAgentId] = useState("");
  const [threadId, setThreadId] = useState("");
  const [message, setMessage] = useState("");
  const [messages, setMessages] = useState([]);
  const [approvals, setApprovals] = useState([]);

  async function api(method, path, body) {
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
      throw new Error(data && data.error ? data.error.message : `请求失败 ${response.status}`);
    }
    return data;
  }

  async function refresh(currentCsrf = csrf) {
    const nextAgents = await api("GET", "/api/v1/agents");
    setAgents(nextAgents);
    setAgentId((current) => current || nextAgents[0]?.id || "");
    const pending = await api("GET", "/api/v1/approvals?status=pending");
    setApprovals(pending);
    return currentCsrf;
  }

  useEffect(() => {
    api("GET", "/api/v1/session")
      .then(async (value) => {
        setSession(value);
        if (!value.auth_required || value.authenticated) await refresh();
      })
      .catch((err) => setError(err.message));
  }, []);

  useEffect(() => {
    if (!threadId) return;
    api("GET", `/api/v1/threads/${threadId}/messages`)
      .then(setMessages)
      .catch((err) => setError(err.message));
  }, [threadId]);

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
    setSession({ auth_required: true, authenticated: false });
  }

  const signedIn = session && (!session.auth_required || session.authenticated);

  return (
    <>
      <header>
        <h1>Personal Agent</h1>
        {session?.auth_required && signedIn ? (
          <button className="secondary" type="button" onClick={logout}>
            退出
          </button>
        ) : null}
      </header>
      {!signedIn ? (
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
              <label>系统提示 <input value={prompt} onChange={(event) => setPrompt(event.target.value)} /></label>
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
                <select value={agentId} onChange={(event) => setAgentId(event.target.value)}>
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
                  } catch (err) {
                    setError(err.message);
                  }
                }}
              >
                新对话
              </button>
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
                  {approval.action_description} · {approval.status}{" "}
                  <button type="button" onClick={() => decide(approval, "approve")}>批准</button>{" "}
                  <button className="secondary" type="button" onClick={() => decide(approval, "reject")}>拒绝</button>
                </li>
              ))}
            </ul>
          </section>
          <p className="error" role="alert">{error}</p>
        </main>
      )}
    </>
  );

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
}
