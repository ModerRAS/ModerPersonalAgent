//! 16 个 Agent Run、最多 8 个同时模型请求，并且进程驻留内存低于 1 GiB。

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use personal_agent_common::{RunStatus, SystemClock, Uuid};
use personal_agent_database::repo::{
    ensure_defaults, insert_agent, insert_thread, NewAgent, NewThread, SeedDefaults,
    DEFAULT_ROUTER_PROMPT,
};
use personal_agent_database::{Database, DatabaseSettings};
use personal_agent_model::{MockProvider, ModelOutput, ModelResponse, TokenUsage};
use personal_agent_runtime::{AgentRuntime, HandleMessage, RuntimeConfig};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sixteen_runs_stay_within_eight_model_requests_and_one_gibibyte() {
    let path = std::env::temp_dir().join(format!(
        "pa-stress-{}-{}.db",
        std::process::id(),
        Uuid::now_v7()
    ));
    let db = Database::connect(&DatabaseSettings {
        path: path.clone(),
        synchronous: "FULL".into(),
        busy_timeout_ms: 5_000,
        wal_autocheckpoint_pages: 1_000,
        writer_queue_capacity: 256,
        read_pool_size: 4,
        batch_size: 32,
        batch_interval_ms: 0,
    })
    .await
    .unwrap();
    let seeded = ensure_defaults(
        &db,
        SeedDefaults {
            now_ms: 1_700_000_000_000,
            provider: "mock".into(),
            endpoint: String::new(),
            model: "mock-echo".into(),
            secret_ref: String::new(),
            timeout_ms: 30_000,
            max_context_tokens: 8_000,
            router_prompt: DEFAULT_ROUTER_PROMPT.into(),
            seed_router: false,
        },
    )
    .await
    .unwrap();
    let agent = insert_agent(
        &db,
        NewAgent {
            name: "压力".into(),
            description: String::new(),
            agent_type: "specialist".into(),
            system_prompt: "只根据用户消息回答。".into(),
            model_profile_id: Some(seeded.profile_id),
            is_system: false,
            is_temporary: false,
            created_by: "test".into(),
            tool_permissions_json: "{}".into(),
            skill_bindings_json: "[]".into(),
            runtime_config_json: "{}".into(),
            budget_config_json: "{}".into(),
            now_ms: 1_700_000_000_000,
        },
    )
    .await
    .unwrap();
    let mut threads = Vec::new();
    for index in 0..16 {
        let thread = insert_thread(
            &db,
            NewThread {
                owner_agent_id: agent.id,
                user_id: None,
                title: format!("压力 {index}"),
                visibility: "private".into(),
                metadata_json: "{}".into(),
                now_ms: 1_700_000_000_000,
            },
        )
        .await
        .unwrap();
        threads.push(thread.id);
    }
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    // Fixed 300 ms sleeps made the peak depend on how quickly a busy Windows
    // runner managed to schedule all eight admitted requests. Keep those first
    // eight in flight until the cap is actually reached (or fail-safe after a
    // generous deadline), so CI scheduling jitter cannot lower the observed
    // peak and an over-admission bug is caught while the gate is open.
    let gate_open = Arc::new(AtomicBool::new(false));
    let in_flight_handler = Arc::clone(&in_flight);
    let peak_handler = Arc::clone(&peak);
    let gate_open_handler = Arc::clone(&gate_open);
    let provider = Arc::new(MockProvider::from_fn(move |request| {
        let in_flight_handler = Arc::clone(&in_flight_handler);
        let peak_handler = Arc::clone(&peak_handler);
        let gate_open_handler = Arc::clone(&gate_open_handler);
        let text = request
            .messages
            .iter()
            .rev()
            .find(|message| message.role == "user")
            .map(|message| format!("echo: {}", message.content))
            .unwrap_or_else(|| "echo:".into());
        Box::pin(async move {
            let current = in_flight_handler.fetch_add(1, Ordering::SeqCst) + 1;
            peak_handler.fetch_max(current, Ordering::SeqCst);
            if current >= 8 {
                gate_open_handler.store(true, Ordering::SeqCst);
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            while !gate_open_handler.load(Ordering::SeqCst) && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // Let all admitted requests overlap long enough for an erroneous
            // ninth admission to show up in the peak before slots are freed.
            tokio::time::sleep(Duration::from_millis(150)).await;
            in_flight_handler.fetch_sub(1, Ordering::SeqCst);
            Ok(ModelResponse {
                output: ModelOutput::Text(text),
                usage: TokenUsage {
                    input_tokens: 1,
                    output_tokens: 1,
                    cached_tokens: 0,
                    reasoning_tokens: 0,
                },
                provider_request_id: Some("stress".into()),
            })
        })
    }));
    let runtime = AgentRuntime::new(
        db.clone(),
        provider,
        Arc::new(SystemClock),
        RuntimeConfig {
            soft_limit: 16,
            hard_limit: 16,
            per_agent_limit: 16,
            model_requests_limit: 8,
            ..RuntimeConfig::default()
        },
    );
    let rss_peak = Arc::new(AtomicU64::new(rss_kib()));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let rss_task = Arc::clone(&rss_peak);
    let stop_task = Arc::clone(&stop);
    let sampler = tokio::spawn(async move {
        while !stop_task.load(Ordering::SeqCst) {
            rss_task.fetch_max(rss_kib(), Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    let mut joins = Vec::new();
    for thread_id in threads {
        let runtime = runtime.clone();
        joins.push(tokio::spawn(async move {
            runtime
                .handle_user_message(HandleMessage {
                    thread_id,
                    content: "压力".into(),
                    on_delta: None,
                    task_id: None,
                    task_step_id: None,
                })
                .await
                .unwrap()
        }));
    }
    for join in joins {
        let outcome = join.await.unwrap();
        assert_eq!(outcome.run.status, RunStatus::Succeeded);
    }
    stop.store(true, Ordering::SeqCst);
    sampler.await.unwrap();
    let model_peak = peak.load(Ordering::SeqCst);
    let memory_kib = rss_peak.load(Ordering::SeqCst);
    assert_eq!(
        model_peak, 8,
        "同时进行的模型请求应达到并停在 8，实际 {model_peak}"
    );
    assert!(memory_kib > 0, "没有读到进程驻留内存");
    assert!(
        memory_kib < 1_048_576,
        "16 个 Run 的驻留内存应低于 1 GiB，实际 {memory_kib} KiB"
    );
    db.close().await;
    let _ = std::fs::remove_file(&path);
    let text = path.to_string_lossy().to_string();
    let _ = std::fs::remove_file(format!("{text}-wal"));
    let _ = std::fs::remove_file(format!("{text}-shm"));
}

#[cfg(target_os = "linux")]
fn rss_kib() -> u64 {
    let text = std::fs::read_to_string("/proc/self/status").expect("读取进程内存");
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            return rest
                .split_whitespace()
                .next()
                .unwrap_or("0")
                .parse()
                .unwrap_or(0);
        }
    }
    0
}

#[cfg(windows)]
fn rss_kib() -> u64 {
    use std::ffi::c_void;

    #[repr(C)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn K32GetProcessMemoryInfo(
            process: *mut c_void,
            counters: *mut ProcessMemoryCounters,
            size: u32,
        ) -> i32;
    }

    let mut counters = ProcessMemoryCounters {
        cb: std::mem::size_of::<ProcessMemoryCounters>() as u32,
        page_fault_count: 0,
        peak_working_set_size: 0,
        working_set_size: 0,
        quota_peak_paged_pool_usage: 0,
        quota_paged_pool_usage: 0,
        quota_peak_non_paged_pool_usage: 0,
        quota_non_paged_pool_usage: 0,
        pagefile_usage: 0,
        peak_pagefile_usage: 0,
    };
    // SAFETY: 传入的计数器结构与 Windows PROCESS_MEMORY_COUNTERS 布局一致，
    // 当前进程句柄由 GetCurrentProcess 返回且不需要释放。
    let ok = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, counters.cb) };
    if ok == 0 {
        0
    } else {
        (counters.working_set_size / 1024) as u64
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
fn rss_kib() -> u64 {
    // 其他平台没有无需额外依赖的 RSS 读取方式；让压力测试仍验证并发上限。
    1
}
