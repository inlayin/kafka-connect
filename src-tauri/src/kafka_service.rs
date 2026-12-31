use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::message::{Headers, Message, Timestamp};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::models::{
    now_ms, vehicle_partition, BrowseOffset, BrowseRequest, BrowseResult, ConnectionConfig,
    ConnectionInfo, KafkaMessageView, MessageHeader, PartitionInfo, SendLog, SendPlan,
    SendSnapshot, VehicleProgress, MAX_BROWSE_LIMIT, MAX_CONSECUTIVE_FAILURES,
    MAX_ERROR_LOG, MAX_INTERVAL_MS, MAX_ROUNDS, MAX_TEMPLATES, MAX_VEHICLES,
};
use crate::template::PreparedTemplate;

const PROGRESS_INTERVAL: Duration = Duration::from_millis(150);
const QUEUE_TIMEOUT: Duration = Duration::from_millis(1_000);

/// The bundled librdkafka resolves `localhost` to IPv6 `::1` first. Many local
/// Kafka installs (and our test broker) advertise `localhost:9092` while only
/// listening on IPv4 `127.0.0.1`, which makes the consumer fail with
/// `BrokerTransportFailure` after the first fetch. Force IPv4 only when every
/// bootstrap entry is a loopback address; remote clusters keep dual-stack.
fn configure_bootstrap(config: &mut ClientConfig, servers: &str) {
    let servers = servers.trim();
    config.set("bootstrap.servers", servers);
    let all_loopback = !servers.is_empty()
        && servers.split(',').all(|entry| {
            let host = entry.trim().trim_start_matches("PLAINTEXT://");
            host.starts_with("localhost:") || host == "localhost" || host.starts_with("127.")
        });
    if all_loopback {
        config.set("broker.address.family", "v4");
    }
}

fn consumer_config(connection: &ConnectionConfig, suffix: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    configure_bootstrap(&mut config, &connection.bootstrap_servers);
    config
        .set(
            "client.id",
            format!("{}-{}", connection.client_id.trim(), suffix),
        )
        // librdkafka 的低层消费者即使只用 assign()（不 subscribe）也要求配置
        // group.id，否则 assign 会返回 "Local: Unknown group"。这里仅做
        // 手动分区分配：不加入消费组、不提交位点，group.id 只用于通过校验。
        .set(
            "group.id",
            format!("{}-{}", connection.client_id.trim(), suffix),
        )
        .set("socket.timeout.ms", connection.timeout_ms.to_string())
        .set(
            "socket.connection.setup.timeout.ms",
            connection.timeout_ms.to_string(),
        )
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set("auto.offset.reset", "earliest");
    config
}

fn fetch_topic(
    consumer: &BaseConsumer,
    connection: &ConnectionConfig,
) -> Result<(Vec<String>, Vec<i32>), String> {
    let metadata = consumer
        .fetch_metadata(
            Some(&connection.topic),
            Duration::from_millis(connection.timeout_ms),
        )
        .map_err(|error| {
            format!(
                "连接 Kafka 失败（{}）：{error}",
                connection.bootstrap_servers.trim()
            )
        })?;

    let brokers: Vec<String> = metadata
        .brokers()
        .iter()
        .map(|broker| format!("{}:{}", broker.host(), broker.port()))
        .collect();

    if brokers.is_empty() {
        return Err(format!(
            "无法从 {} 获取 Broker 信息，请检查地址和网络",
            connection.bootstrap_servers.trim()
        ));
    }

    let topic = metadata
        .topics()
        .iter()
        .find(|item| item.name() == connection.topic)
        .ok_or_else(|| {
            format!(
                "主题「{}」不存在。请确认主题名称，或先在 Kafka 中创建该主题。",
                connection.topic
            )
        })?;

    if let Some(error) = topic.error() {
        return Err(format!("主题「{}」不可用：{error:?}", connection.topic));
    }

    let mut partition_ids: Vec<i32> = topic.partitions().iter().map(|p| p.id()).collect();
    partition_ids.sort_unstable();
    partition_ids.dedup();

    if partition_ids.is_empty() {
        return Err(format!("主题「{}」没有任何分区", connection.topic));
    }

    Ok((brokers, partition_ids))
}

fn check_connection_blocking(connection: ConnectionConfig) -> Result<ConnectionInfo, String> {
    let started = Instant::now();
    let consumer: BaseConsumer = consumer_config(&connection, "check")
        .create()
        .map_err(|error| format!("创建 Kafka 客户端失败：{error}"))?;
    let (brokers, partition_ids) = fetch_topic(&consumer, &connection)?;

    let mut partitions = Vec::with_capacity(partition_ids.len());
    for id in &partition_ids {
        let (low, high) = consumer
            .fetch_watermarks(
                &connection.topic,
                *id,
                Duration::from_millis(connection.timeout_ms.min(3_000).max(100)),
            )
            .map_err(|error| {
                format!(
                    "读取主题「{}」分区 {} 的偏移失败：{error}",
                    connection.topic, id
                )
            })?;
        partitions.push(PartitionInfo {
            id: *id,
            low,
            high,
            count: if low >= 0 && high >= low {
                high - low
            } else {
                0
            },
            error: None,
        });
    }

    Ok(ConnectionInfo {
        brokers,
        topic: connection.topic,
        partition_count: partitions.len(),
        partitions,
        elapsed_ms: started.elapsed().as_millis() as u64,
    })
}

/// Test connectivity, resolve the topic and read low/high watermarks.
pub async fn check_connection(connection: ConnectionConfig) -> Result<ConnectionInfo, String> {
    let connection = connection.normalized();
    connection.validate()?;
    tokio::task::spawn_blocking(move || check_connection_blocking(connection))
        .await
        .map_err(|error| format!("连接检测任务异常终止：{error}"))?
}

fn fetch_partition_ids_blocking(connection: &ConnectionConfig) -> Result<Vec<i32>, String> {
    let consumer: BaseConsumer = consumer_config(connection, "prepare")
        .create()
        .map_err(|error| format!("创建 Kafka 客户端失败：{error}"))?;
    let (_, partition_ids) = fetch_topic(&consumer, connection)?;
    Ok(partition_ids)
}

/// A fully validated send plan. Creating this performs all template parsing and
/// one metadata round-trip, so the actual send task can start without surprises.
#[derive(Clone, Debug)]
pub struct PreparedSend {
    pub connection: ConnectionConfig,
    pub topic: String,
    /// Sorted, de-duplicated (vehicle, partition) pairs.
    pub vehicles: Vec<(u32, i32)>,
    pub templates: Vec<PreparedTemplate>,
    pub interval_ms: u64,
    pub max_rounds: Option<u64>,
    pub refresh_time: bool,
    pub auto_train_id: bool,
    pub planned: Option<u64>,
    pub partition_count: usize,
}

impl PreparedSend {
    pub fn initial_snapshot(&self, run_id: &str) -> SendSnapshot {
        SendSnapshot {
            run_id: run_id.to_string(),
            state: "running".to_string(),
            started_at_ms: now_ms(),
            finished_at_ms: None,
            planned: self.planned,
            total_templates: self.templates.len(),
            interval_ms: self.interval_ms,
            topic: self.topic.clone(),
            attempted: 0,
            delivered: 0,
            failed: 0,
            vehicles: self
                .vehicles
                .iter()
                .map(|(vehicle, partition)| VehicleProgress {
                    vehicle: *vehicle,
                    partition: *partition,
                    attempted: 0,
                    delivered: 0,
                    failed: 0,
                    state: "idle".to_string(),
                    last_error: None,
                })
                .collect(),
            errors: Vec::new(),
            message: None,
        }
    }
}

fn validate_connection(connection: &ConnectionConfig) -> Result<ConnectionConfig, String> {
    let normalized = connection.normalized();
    normalized.validate()?;
    Ok(normalized)
}

/// Validate templates and vehicle selection, then check that every selected
/// vehicle's partition actually exists in the topic.
pub async fn prepare_send(plan: SendPlan) -> Result<PreparedSend, String> {
    let connection = validate_connection(&plan.connection)?;

    if plan.interval_ms > MAX_INTERVAL_MS {
        return Err(format!(
            "报文间隔不能超过 {MAX_INTERVAL_MS} ms（1 小时）"
        ));
    }

    if let Some(rounds) = plan.max_rounds {
        if rounds == 0 {
            return Err("循环轮次必须大于 0；如需持续发送，请开启无限循环模式".to_string());
        }
        if rounds > MAX_ROUNDS {
            return Err(format!("循环轮次不能超过 {MAX_ROUNDS}"));
        }
    }

    let mut vehicles: Vec<u32> = plan.vehicles.clone();
    vehicles.sort_unstable();
    vehicles.dedup();
    if vehicles.is_empty() {
        return Err("请至少选择一辆车".to_string());
    }
    if vehicles.len() > MAX_VEHICLES as usize {
        return Err(format!("一次最多选择 {MAX_VEHICLES} 辆车"));
    }
    let mut vehicle_pairs = Vec::with_capacity(vehicles.len());
    for vehicle in &vehicles {
        vehicle_pairs.push((*vehicle, vehicle_partition(*vehicle)?));
    }

    if plan.templates.is_empty() {
        return Err("请至少保留一条报文模板".to_string());
    }
    if plan.templates.len() > MAX_TEMPLATES {
        return Err(format!("一次最多循环 {MAX_TEMPLATES} 条报文"));
    }

    let mut templates = Vec::with_capacity(plan.templates.len());
    for (index, template) in plan.templates.iter().enumerate() {
        templates.push(PreparedTemplate::prepare(template, index)?);
    }

    let connection_for_metadata = connection.clone();
    let partition_ids = tokio::task::spawn_blocking(move || {
        fetch_partition_ids_blocking(&connection_for_metadata)
    })
    .await
    .map_err(|error| format!("读取主题信息任务异常终止：{error}"))??;

    let available: BTreeSet<i32> = partition_ids.iter().copied().collect();
    let missing: Vec<(u32, i32)> = vehicle_pairs
        .iter()
        .filter(|(_, partition)| !available.contains(partition))
        .copied()
        .collect();
    if !missing.is_empty() {
        let (vehicle, partition) = missing[0];
        return Err(format!(
            "主题「{}」只有 {} 个分区（0–{}），车辆 {} 需要分区 {}，超出可用范围。请减少车辆数量，或为该主题增加分区后重试。",
            connection.topic,
            partition_ids.len(),
            partition_ids.len().saturating_sub(1),
            vehicle,
            partition
        ));
    }

    let planned = plan.max_rounds.map(|rounds| {
        (vehicles.len() as u64)
            .saturating_mul(templates.len() as u64)
            .saturating_mul(rounds)
    });

    Ok(PreparedSend {
        topic: connection.topic.clone(),
        connection,
        vehicles: vehicle_pairs,
        templates,
        interval_ms: plan.interval_ms,
        max_rounds: plan.max_rounds,
        refresh_time: plan.refresh_time,
        auto_train_id: plan.auto_train_id,
        planned,
        partition_count: partition_ids.len(),
    })
}

#[derive(Clone)]
struct RunContext {
    producer: FutureProducer,
    topic: String,
    templates: Arc<Vec<PreparedTemplate>>,
    interval_ms: u64,
    max_rounds: Option<u64>,
    refresh_time: bool,
    auto_train_id: bool,
    cancel: CancellationToken,
    shared: Arc<Mutex<SendSnapshot>>,
    max_consecutive_failures: u32,
}

fn lock_snapshot(shared: &Arc<Mutex<SendSnapshot>>) -> std::sync::MutexGuard<'_, SendSnapshot> {
    shared.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn push_error(
    snapshot: &mut SendSnapshot,
    vehicle: Option<u32>,
    partition: Option<i32>,
    message: String,
) {
    if snapshot.errors.len() >= MAX_ERROR_LOG {
        snapshot.errors.remove(0);
    }
    snapshot.errors.push(SendLog {
        timestamp_ms: now_ms(),
        vehicle,
        partition,
        message,
    });
}

fn mark_success(shared: &Arc<Mutex<SendSnapshot>>, index: usize) {
    let mut snapshot = lock_snapshot(shared);
    snapshot.attempted += 1;
    snapshot.delivered += 1;
    if let Some(progress) = snapshot.vehicles.get_mut(index) {
        progress.attempted += 1;
        progress.delivered += 1;
    }
}

fn mark_failure(
    shared: &Arc<Mutex<SendSnapshot>>,
    index: usize,
    vehicle: u32,
    partition: i32,
    message: String,
) {
    let mut snapshot = lock_snapshot(shared);
    snapshot.attempted += 1;
    snapshot.failed += 1;
    if let Some(progress) = snapshot.vehicles.get_mut(index) {
        progress.attempted += 1;
        progress.failed += 1;
        progress.last_error = Some(message.clone());
    }
    push_error(&mut snapshot, Some(vehicle), Some(partition), message);
}

async fn vehicle_loop(context: RunContext, index: usize, vehicle: u32, partition: i32) {
    {
        let mut snapshot = lock_snapshot(&context.shared);
        if let Some(progress) = snapshot.vehicles.get_mut(index) {
            progress.state = "running".to_string();
        }
    }

    let mut consecutive_failures = 0u32;
    let mut aborted = false;
    let mut last_error: Option<String> = None;
    let mut round = 0u64;

    'outer: loop {
        if let Some(max_rounds) = context.max_rounds {
            if round >= max_rounds {
                break;
            }
        }

        for template in context.templates.iter() {
            if context.cancel.is_cancelled() {
                break 'outer;
            }

            let timestamp = now_ms();
            let payload = match template.render(
                vehicle,
                partition,
                timestamp,
                context.refresh_time,
                context.auto_train_id,
            ) {
                Ok(payload) => payload,
                Err(error) => {
                    let message = format!("生成报文失败：{error}");
                    mark_failure(&context.shared, index, vehicle, partition, message.clone());
                    last_error = Some(message);
                    consecutive_failures += 1;
                    if consecutive_failures >= context.max_consecutive_failures {
                        aborted = true;
                        break 'outer;
                    }
                    continue;
                }
            };

            let record = FutureRecord::<(), str>::to(&context.topic)
                .partition(partition)
                .payload(payload.as_str());

            // On cancellation, stop waiting for an in-flight acknowledgement so
            // the run stops promptly. The message may still be delivered by the
            // background producer thread, but no further messages are enqueued.
            let outcome = tokio::select! {
                result = context.producer.send(record, QUEUE_TIMEOUT) => Some(result),
                _ = context.cancel.cancelled() => None,
            };

            match outcome {
                None => break 'outer,
                Some(Ok(delivery)) => {
                    debug_assert_eq!(delivery.partition, partition);
                    mark_success(&context.shared, index);
                    consecutive_failures = 0;
                }
                Some(Err((error, _owned))) => {
                    let message = format!("发送到分区 {partition} 失败：{error}");
                    mark_failure(&context.shared, index, vehicle, partition, message.clone());
                    last_error = Some(message);
                    consecutive_failures += 1;
                    if consecutive_failures >= context.max_consecutive_failures {
                        aborted = true;
                        break 'outer;
                    }
                }
            }

            if context.interval_ms > 0 && !context.cancel.is_cancelled() {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(context.interval_ms)) => {}
                    _ = context.cancel.cancelled() => break 'outer,
                }
            }
        }

        round += 1;
    }

    let cancelled = context.cancel.is_cancelled();
    let mut snapshot = lock_snapshot(&context.shared);
    if let Some(progress) = snapshot.vehicles.get_mut(index) {
        progress.state = if cancelled {
            "stopped".to_string()
        } else if aborted {
            "failed".to_string()
        } else {
            "completed".to_string()
        };
    }
    if aborted && !cancelled {
        let detail = last_error
            .map(|error| format!("，最近错误：{error}"))
            .unwrap_or_default();
        push_error(
            &mut snapshot,
            Some(vehicle),
            Some(partition),
            format!(
                "车辆 {vehicle} 连续 {} 次发送失败，已停止该车辆{detail}",
                context.max_consecutive_failures
            ),
        );
    }
}

fn producer_config(connection: &ConnectionConfig, run_id: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    configure_bootstrap(&mut config, &connection.bootstrap_servers);
    config
        .set(
            "client.id",
            format!("{}-{}", connection.client_id.trim(), run_id),
        )
        .set("socket.timeout.ms", connection.timeout_ms.to_string())
        .set(
            "socket.connection.setup.timeout.ms",
            connection.timeout_ms.to_string(),
        )
        .set("message.timeout.ms", connection.timeout_ms.to_string())
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("linger.ms", "0");
    config
}

/// Execute a prepared plan. Every vehicle gets its own Tokio task and sends its
/// own sequential stream to `vehicle - 1`; vehicles therefore send concurrently
/// while ordering within each partition is preserved.
pub async fn run_prepared<F>(
    prepared: PreparedSend,
    run_id: String,
    cancel: CancellationToken,
    on_snapshot: F,
) -> SendSnapshot
where
    F: Fn(SendSnapshot) + Send + Sync + 'static,
{
    let shared = Arc::new(Mutex::new(prepared.initial_snapshot(&run_id)));
    on_snapshot(lock_snapshot(&shared).clone());

    let producer: FutureProducer = match producer_config(&prepared.connection, &run_id).create() {
        Ok(producer) => producer,
        Err(error) => {
            let mut snapshot = lock_snapshot(&shared);
            snapshot.state = "failed".to_string();
            snapshot.finished_at_ms = Some(now_ms());
            snapshot.message = Some(format!("创建 Kafka 生产者失败：{error}"));
            drop(snapshot);
            let final_snapshot = lock_snapshot(&shared).clone();
            on_snapshot(final_snapshot.clone());
            return final_snapshot;
        }
    };

    let templates = Arc::new(prepared.templates.clone());
    let context = RunContext {
        producer,
        topic: prepared.topic.clone(),
        templates,
        interval_ms: prepared.interval_ms,
        max_rounds: prepared.max_rounds,
        refresh_time: prepared.refresh_time,
        auto_train_id: prepared.auto_train_id,
        cancel: cancel.clone(),
        shared: shared.clone(),
        max_consecutive_failures: MAX_CONSECUTIVE_FAILURES,
    };

    let mut tasks = JoinSet::new();
    for (index, (vehicle, partition)) in prepared.vehicles.iter().copied().enumerate() {
        tasks.spawn(vehicle_loop(context.clone(), index, vehicle, partition));
    }

    let mut ticker = tokio::time::interval(PROGRESS_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await; // consume the immediate first tick

    let mut cancel_announced = false;
    let mut join_error: Option<String> = None;

    while !tasks.is_empty() {
        tokio::select! {
            _ = ticker.tick() => {
                if !cancel.is_cancelled() {
                    on_snapshot(lock_snapshot(&shared).clone());
                }
            }
            _ = cancel.cancelled(), if !cancel_announced => {
                cancel_announced = true;
                {
                    let mut snapshot = lock_snapshot(&shared);
                    if snapshot.state == "running" {
                        snapshot.state = "cancelling".to_string();
                    }
                }
                on_snapshot(lock_snapshot(&shared).clone());
            }
            joined = tasks.join_next() => {
                match joined {
                    Some(Ok(())) => {}
                    Some(Err(error)) => {
                        join_error = Some(format!("发送子任务异常终止：{error}"));
                        let mut snapshot = lock_snapshot(&shared);
                        push_error(&mut snapshot, None, None, join_error.clone().unwrap_or_default());
                    }
                    None => {}
                }
            }
        }
    }

    let mut snapshot = lock_snapshot(&shared).clone();
    let vehicle_states: Vec<&str> = snapshot
        .vehicles
        .iter()
        .map(|progress| progress.state.as_str())
        .collect();
    let all_vehicles_failed =
        !vehicle_states.is_empty() && vehicle_states.iter().all(|state| *state == "failed");

    snapshot.state = if cancel.is_cancelled() {
        "cancelled".to_string()
    } else if join_error.is_some()
        || all_vehicles_failed
        || (snapshot.delivered == 0 && snapshot.failed > 0)
    {
        "failed".to_string()
    } else {
        "completed".to_string()
    };
    snapshot.finished_at_ms = Some(now_ms());
    snapshot.message = Some(if let Some(error) = join_error {
        error
    } else if snapshot.state == "cancelled" {
        "发送已停止".to_string()
    } else if snapshot.state == "failed" {
        "发送失败，请查看最近错误".to_string()
    } else if snapshot.failed > 0 {
        format!("发送结束，其中 {} 条失败", snapshot.failed)
    } else {
        "发送完成".to_string()
    });

    {
        let mut state = lock_snapshot(&shared);
        *state = snapshot.clone();
    }
    on_snapshot(snapshot.clone());
    snapshot
}

/// Browse recent or earliest records from selected partitions without joining a
/// consumer group. `Latest` reads the tail window `[high - limit, high)` per
/// partition; the overall result is still capped by `limit`.
pub async fn browse_messages(request: BrowseRequest) -> Result<BrowseResult, String> {
    let connection = validate_connection(&request.connection)?;
    if request.limit == 0 || request.limit > MAX_BROWSE_LIMIT {
        return Err(format!("每次最多读取 {MAX_BROWSE_LIMIT} 条消息，且至少为 1 条"));
    }
    if !(100..=60_000).contains(&request.timeout_ms) {
        return Err("查询等待时间需在 100–60000 ms 之间".to_string());
    }

    let mut partitions = request.partitions.clone();
    partitions.sort_unstable();
    partitions.dedup();

    tokio::task::spawn_blocking(move || {
        browse_messages_blocking(connection, partitions, request.offset, request.limit, request.timeout_ms)
    })
    .await
    .map_err(|error| format!("读取 Kafka 消息任务异常终止：{error}"))?
}

fn browse_messages_blocking(
    connection: ConnectionConfig,
    requested_partitions: Vec<i32>,
    offset_mode: BrowseOffset,
    limit: u32,
    timeout_ms: u64,
) -> Result<BrowseResult, String> {
    let started = Instant::now();
    let consumer: BaseConsumer = consumer_config(&connection, "browse")
        .create()
        .map_err(|error| format!("创建 Kafka 消费者失败：{error}"))?;

    // Reuse the metadata helper for broker reachability and partition ids.
    let (_, all_partitions) = fetch_topic(&consumer, &connection)?;
    let available: BTreeSet<i32> = all_partitions.iter().copied().collect();

    let target_partitions: Vec<i32> = if requested_partitions.is_empty() {
        all_partitions.clone()
    } else {
        for partition in &requested_partitions {
            if !available.contains(partition) {
                return Err(format!(
                    "分区 {partition} 不存在；主题「{}」可用分区为 0–{}",
                    connection.topic,
                    all_partitions.len().saturating_sub(1)
                ));
            }
        }
        requested_partitions
    };

    let mut assignment = TopicPartitionList::new();
    let mut earliest_offsets: Vec<(i32, i64)> = Vec::with_capacity(target_partitions.len());
    for partition in &target_partitions {
        let (low, high) = consumer
            .fetch_watermarks(
                &connection.topic,
                *partition,
                Duration::from_millis(connection.timeout_ms.min(3_000).max(100)),
            )
            .map_err(|error| {
                format!(
                    "读取主题「{}」分区 {} 的偏移失败：{error}",
                    connection.topic, partition
                )
            })?;
        let start = if low < 0 || high < low {
            0
        } else {
            match offset_mode {
                BrowseOffset::Earliest => low,
                BrowseOffset::Latest => high.saturating_sub(limit as i64).max(low),
            }
        };
        assignment
            .add_partition_offset(&connection.topic, *partition, Offset::Offset(start))
            .map_err(|error| format!("设置分区 {partition} 的起始偏移失败：{error}"))?;
        earliest_offsets.push((*partition, start));
    }

    consumer
        .assign(&assignment)
        .map_err(|error| format!("分配 Kafka 分区失败：{error}"))?;

    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    let mut messages = Vec::new();
    let mut eof_partitions: BTreeSet<i32> = BTreeSet::new();

    while messages.len() < limit as usize {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let wait = deadline.saturating_duration_since(now).min(Duration::from_millis(100));
        match consumer.poll(wait) {
            None => {}
            Some(Ok(message)) => {
                let raw_payload = message.payload().unwrap_or(&[]);
                let size = raw_payload.len();
                let payload = String::from_utf8_lossy(raw_payload).into_owned();
                let key = message
                    .key()
                    .map(|value| String::from_utf8_lossy(value).into_owned());
                let timestamp = message.timestamp();
                let (timestamp_ms, timestamp_type) = match timestamp {
                    Timestamp::NotAvailable => (None, "unavailable"),
                    Timestamp::CreateTime(value) => (Some(value), "createTime"),
                    Timestamp::LogAppendTime(value) => (Some(value), "logAppendTime"),
                };
                let headers = message
                    .headers()
                    .map(|headers| {
                        headers
                            .iter()
                            .map(|header| MessageHeader {
                                key: header.key.to_string(),
                                value: header
                                    .value
                                    .map(|value| String::from_utf8_lossy(value).into_owned()),
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();

                messages.push(KafkaMessageView {
                    partition: message.partition(),
                    offset: message.offset(),
                    timestamp_ms,
                    timestamp_type: timestamp_type.to_string(),
                    key,
                    payload,
                    size,
                    headers,
                });
            }
            Some(Err(KafkaError::PartitionEOF(partition))) => {
                eof_partitions.insert(partition);
                if eof_partitions.len() >= target_partitions.len() {
                    break;
                }
            }
            Some(Err(error)) => {
                // Return partial data if we already have messages; otherwise
                // surface the broker error directly to the user.
                if messages.is_empty() {
                    return Err(format!("读取 Kafka 消息失败：{error}"));
                }
                break;
            }
        }
    }

    let _ = earliest_offsets;
    messages.sort_by_key(|message| (message.partition, message.offset));

    Ok(BrowseResult {
        topic: connection.topic,
        partitions: target_partitions,
        offset: offset_mode,
        limit,
        messages,
        elapsed_ms: started.elapsed().as_millis() as u64,
    })
}
