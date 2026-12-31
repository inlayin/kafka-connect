pub mod kafka_service;
pub mod message_dir;
pub mod models;
pub mod template;

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tauri::async_runtime::JoinHandle;
use tauri::{AppHandle, Emitter, Manager, State};
use tauri_plugin_dialog::DialogExt;
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

use crate::models::{
    now_ms, BrowseRequest, BrowseResult, ConnectionConfig, ConnectionInfo, SendPlan, SendSnapshot,
    StartSendAck,
};
use crate::message_dir::{MessageDirSnapshot, WriteMessageAck};

static RUN_COUNTER: AtomicU64 = AtomicU64::new(1);

struct ActiveRun {
    run_id: String,
    cancel: CancellationToken,
    latest: Arc<Mutex<Option<SendSnapshot>>>,
    task: JoinHandle<SendSnapshot>,
}

#[derive(Default)]
struct AppState {
    active: AsyncMutex<Option<ActiveRun>>,
    message_cache: Arc<message_dir::MessageDirCache>,
}

#[tauri::command]
async fn check_connection(connection: ConnectionConfig) -> Result<ConnectionInfo, String> {
    kafka_service::check_connection(connection).await
}

#[tauri::command]
async fn browse_messages(request: BrowseRequest) -> Result<BrowseResult, String> {
    kafka_service::browse_messages(request).await
}

#[tauri::command]
fn sample_message() -> String {
    include_str!("../../samples/kafka-message.sample.json").to_string()
}

#[tauri::command]
async fn pick_message_dir(app: AppHandle) -> Result<Option<String>, String> {
    let (tx, rx) = tokio::sync::oneshot::channel::<Option<String>>();
    app.dialog()
        .file()
        .set_title("选择报文目录（目录内的 .json 文件按文件名顺序组成循环报文）")
        .pick_folder(move |folder| {
            let path = folder
                .and_then(|file_path| file_path.into_path().ok())
                .map(|path| path.to_string_lossy().to_string());
            let _ = tx.send(path);
        });
    rx.await
        .map_err(|_| "选择目录对话框被关闭或未能返回结果".to_string())
}

#[tauri::command]
async fn scan_message_dir(
    state: State<'_, AppState>,
    path: String,
    force: Option<bool>,
) -> Result<MessageDirSnapshot, String> {
    let cache = state.message_cache.clone();
    let force = force.unwrap_or(false);
    tokio::task::spawn_blocking(move || {
        message_dir::scan_message_dir(&path, &cache, force)
    })
    .await
    .map_err(|error| format!("扫描报文目录任务失败：{error}"))?
}

#[tauri::command]
async fn write_message_file(
    state: State<'_, AppState>,
    dir_path: String,
    file_name: String,
    content: String,
) -> Result<WriteMessageAck, String> {
    let cache = state.message_cache.clone();
    tokio::task::spawn_blocking(move || {
        message_dir::write_message_file(&dir_path, &file_name, &content, &cache)
    })
    .await
    .map_err(|error| format!("保存报文文件任务失败：{error}"))?
}

#[tauri::command]
fn load_state(app: AppHandle) -> Result<Option<serde_json::Value>, String> {
    let path = state_path(&app)?;
    if !path.exists() {
        return Ok(None);
    }
    let content = fs::read_to_string(&path)
        .map_err(|error| format!("读取本地配置失败（{}）：{error}", path.display()))?;
    if content.trim().is_empty() {
        return Ok(None);
    }
    serde_json::from_str(&content)
        .map(Some)
        .map_err(|error| format!("本地配置文件格式错误（{}）：{error}", path.display()))
}

#[tauri::command]
fn save_state(app: AppHandle, state: serde_json::Value) -> Result<(), String> {
    let path = state_path(&app)?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|error| format!("创建配置目录失败（{}）：{error}", parent.display()))?;
    }
    let text = serde_json::to_string_pretty(&state)
        .map_err(|error| format!("序列化本地配置失败：{error}"))?;
    fs::write(&path, text).map_err(|error| format!("保存本地配置失败（{}）：{error}", path.display()))
}

fn state_path(app: &AppHandle) -> Result<PathBuf, String> {
    let dir = app
        .path()
        .app_config_dir()
        .map_err(|error| format!("获取应用配置目录失败：{error}"))?;
    Ok(dir.join("state.json"))
}

#[tauri::command]
async fn start_send(
    app: AppHandle,
    state: State<'_, AppState>,
    plan: SendPlan,
) -> Result<StartSendAck, String> {
    let prepared = kafka_service::prepare_send(plan).await?;

    let mut active = state.active.lock().await;
    if let Some(run) = active.as_ref() {
        let still_running = !run.task.inner().is_finished()
            || run
                .latest
                .lock()
                .ok()
                .and_then(|latest| latest.as_ref().map(SendSnapshot::is_active))
                .unwrap_or(false);
        if still_running {
            return Err("已有发送任务正在运行，请先停止当前任务或等待其结束".to_string());
        }
    }

    let run_id = format!("run-{}-{}", now_ms(), RUN_COUNTER.fetch_add(1, Ordering::Relaxed));
    let initial = prepared.initial_snapshot(&run_id);
    let latest: Arc<Mutex<Option<SendSnapshot>>> = Arc::new(Mutex::new(Some(initial.clone())));
    let cancel = CancellationToken::new();

    let latest_for_task = latest.clone();
    let cancel_for_task = cancel.clone();
    let run_id_for_task = run_id.clone();
    let app_for_task = app.clone();
    let task = tauri::async_runtime::spawn(async move {
        let latest_for_callback = latest_for_task.clone();
        let app_for_callback = app_for_task.clone();
        kafka_service::run_prepared(
            prepared,
            run_id_for_task,
            cancel_for_task,
            move |snapshot| {
                if let Ok(mut latest) = latest_for_callback.lock() {
                    *latest = Some(snapshot.clone());
                }
                let _ = app_for_callback.emit("send-progress", &snapshot);
            },
        )
        .await
    });

    *active = Some(ActiveRun {
        run_id: run_id.clone(),
        cancel,
        latest,
        task,
    });
    drop(active);

    let _ = app.emit("send-progress", &initial);
    Ok(StartSendAck {
        run_id,
        snapshot: initial,
    })
}

#[tauri::command]
async fn cancel_send(
    state: State<'_, AppState>,
    run_id: Option<String>,
) -> Result<bool, String> {
    let active = state.active.lock().await;
    let Some(run) = active.as_ref() else {
        return Err("当前没有正在运行的发送任务".to_string());
    };
    if let Some(requested) = run_id.as_deref() {
        if requested != run.run_id {
            return Err("请求停止的任务不是当前运行中的任务".to_string());
        }
    }
    if run.task.inner().is_finished() {
        return Err("发送任务已经结束".to_string());
    }
    run.cancel.cancel();
    Ok(true)
}

#[tauri::command]
async fn get_active_send(state: State<'_, AppState>) -> Result<Option<SendSnapshot>, String> {
    let active = state.active.lock().await;
    let Some(run) = active.as_ref() else {
        return Ok(None);
    };
    let snapshot = run
        .latest
        .lock()
        .map_err(|_| "读取发送状态失败：内部状态已损坏".to_string())?
        .clone();
    Ok(snapshot)
}

pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .manage(AppState::default())
        .invoke_handler(tauri::generate_handler![
            check_connection,
            browse_messages,
            sample_message,
            pick_message_dir,
            scan_message_dir,
            write_message_file,
            load_state,
            save_state,
            start_send,
            cancel_send,
            get_active_send
        ])
        .run(tauri::generate_context!())
        .expect("启动 Kafka Forge 失败");
}
