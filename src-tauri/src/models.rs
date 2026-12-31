use serde::{Deserialize, Serialize};

pub const DEFAULT_BOOTSTRAP_SERVERS: &str = "localhost:9092";
pub const DEFAULT_TOPIC: &str = "TrainData_PMA8S_RiomDedup";
pub const DEFAULT_CLIENT_ID: &str = "kafka-forge";
pub const DEFAULT_TIMEOUT_MS: u64 = 5_000;

/// Upper bounds keep the desktop UI usable while leaving ample headroom over
/// the 42-vehicle / 42-partition deployment this tool was built for.
pub const MAX_VEHICLES: u32 = 512;
pub const MAX_TEMPLATES: usize = 256;
pub const MAX_ROUNDS: u64 = 10_000_000;
pub const MAX_INTERVAL_MS: u64 = 3_600_000;
pub const MAX_BROWSE_LIMIT: u32 = 500;
pub const MAX_CONSECUTIVE_FAILURES: u32 = 20;
pub const MAX_ERROR_LOG: usize = 30;

fn default_bootstrap() -> String {
    DEFAULT_BOOTSTRAP_SERVERS.to_string()
}

fn default_topic() -> String {
    DEFAULT_TOPIC.to_string()
}

fn default_client_id() -> String {
    DEFAULT_CLIENT_ID.to_string()
}

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionConfig {
    #[serde(default = "default_bootstrap")]
    pub bootstrap_servers: String,
    #[serde(default = "default_topic")]
    pub topic: String,
    #[serde(default = "default_client_id")]
    pub client_id: String,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            bootstrap_servers: default_bootstrap(),
            topic: default_topic(),
            client_id: default_client_id(),
            timeout_ms: default_timeout_ms(),
        }
    }
}

impl ConnectionConfig {
    pub fn normalized(&self) -> Self {
        let clean = |value: &str, fallback: &str| {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                fallback.to_string()
            } else {
                trimmed.to_string()
            }
        };
        Self {
            bootstrap_servers: clean(&self.bootstrap_servers, DEFAULT_BOOTSTRAP_SERVERS),
            topic: clean(&self.topic, DEFAULT_TOPIC),
            client_id: clean(&self.client_id, DEFAULT_CLIENT_ID),
            timeout_ms: self.timeout_ms,
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.bootstrap_servers.trim().is_empty() {
            return Err("Kafka 地址不能为空，例如 localhost:9092".to_string());
        }
        if self.bootstrap_servers.contains(char::is_whitespace) {
            return Err("Kafka 地址中不能包含空格，多个地址请用英文逗号分隔".to_string());
        }
        if self.topic.trim().is_empty() {
            return Err("Topic 不能为空".to_string());
        }
        if self.topic.chars().any(char::is_whitespace) {
            return Err("Topic 名称中不能包含空白字符".to_string());
        }
        if self.client_id.trim().is_empty() {
            return Err("Client ID 不能为空".to_string());
        }
        if !(100..=60_000).contains(&self.timeout_ms) {
            return Err("超时时间需在 100–60000 ms 之间".to_string());
        }
        Ok(())
    }
}

/// Vehicle numbers are 1-based; Kafka partitions are 0-based.
/// 1 号车 → 0 分区，42 号车 → 41 分区，其余依次类推。
pub fn vehicle_partition(vehicle: u32) -> Result<i32, String> {
    if vehicle == 0 || vehicle > MAX_VEHICLES {
        return Err(format!("车辆号需在 1–{MAX_VEHICLES} 之间，收到 {vehicle}"));
    }
    Ok((vehicle - 1) as i32)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendTemplate {
    #[serde(default)]
    pub name: String,
    pub content: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendPlan {
    pub connection: ConnectionConfig,
    #[serde(default)]
    pub vehicles: Vec<u32>,
    #[serde(default)]
    pub templates: Vec<SendTemplate>,
    #[serde(default)]
    pub interval_ms: u64,
    /// `None` means keep looping until the run is stopped.
    #[serde(default)]
    pub max_rounds: Option<u64>,
    #[serde(default = "default_true")]
    pub refresh_time: bool,
    #[serde(default = "default_true")]
    pub auto_train_id: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartSendAck {
    pub run_id: String,
    pub snapshot: SendSnapshot,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VehicleProgress {
    pub vehicle: u32,
    pub partition: i32,
    pub attempted: u64,
    pub delivered: u64,
    pub failed: u64,
    /// idle | running | completed | failed | stopped
    pub state: String,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendLog {
    pub timestamp_ms: i64,
    pub vehicle: Option<u32>,
    pub partition: Option<i32>,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendSnapshot {
    pub run_id: String,
    /// running | cancelling | completed | cancelled | failed
    pub state: String,
    pub started_at_ms: i64,
    pub finished_at_ms: Option<i64>,
    /// Expected message count for finite runs, or `None` for endless loops.
    pub planned: Option<u64>,
    pub total_templates: usize,
    pub interval_ms: u64,
    pub topic: String,
    pub attempted: u64,
    pub delivered: u64,
    pub failed: u64,
    pub vehicles: Vec<VehicleProgress>,
    pub errors: Vec<SendLog>,
    pub message: Option<String>,
}

impl SendSnapshot {
    pub fn is_active(&self) -> bool {
        self.state == "running" || self.state == "cancelling"
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionInfo {
    pub id: i32,
    pub low: i64,
    pub high: i64,
    pub count: i64,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionInfo {
    pub brokers: Vec<String>,
    pub topic: String,
    pub partition_count: usize,
    pub partitions: Vec<PartitionInfo>,
    pub elapsed_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum BrowseOffset {
    Earliest,
    Latest,
}

fn default_browse_offset() -> BrowseOffset {
    BrowseOffset::Latest
}

fn default_browse_limit() -> u32 {
    20
}

fn default_browse_timeout_ms() -> u64 {
    3_000
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowseRequest {
    pub connection: ConnectionConfig,
    /// Empty means all partitions of the topic.
    #[serde(default)]
    pub partitions: Vec<i32>,
    #[serde(default = "default_browse_offset")]
    pub offset: BrowseOffset,
    #[serde(default = "default_browse_limit")]
    pub limit: u32,
    #[serde(default = "default_browse_timeout_ms")]
    pub timeout_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageHeader {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KafkaMessageView {
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: Option<i64>,
    pub timestamp_type: String,
    pub key: Option<String>,
    pub payload: String,
    pub size: usize,
    pub headers: Vec<MessageHeader>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowseResult {
    pub topic: String,
    pub partitions: Vec<i32>,
    pub offset: BrowseOffset,
    pub limit: u32,
    pub messages: Vec<KafkaMessageView>,
    pub elapsed_ms: u64,
}

/// Current wall-clock time in milliseconds since the Unix epoch.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vehicle_one_maps_to_partition_zero() {
        assert_eq!(vehicle_partition(1).unwrap(), 0);
    }

    #[test]
    fn vehicle_42_maps_to_partition_41() {
        assert_eq!(vehicle_partition(42).unwrap(), 41);
    }

    #[test]
    fn vehicle_zero_and_oversized_are_rejected() {
        assert!(vehicle_partition(0).is_err());
        assert!(vehicle_partition(MAX_VEHICLES + 1).is_err());
    }

    #[test]
    fn connection_validation_reports_clear_errors() {
        let mut config = ConnectionConfig::default();
        assert!(config.validate().is_ok());

        config.bootstrap_servers = " ".into();
        assert!(config.validate().unwrap_err().contains("地址不能为空"));

        config = ConnectionConfig::default();
        config.bootstrap_servers = "a:9092, b:9092".into();
        assert!(config.validate().unwrap_err().contains("空格"));

        config = ConnectionConfig::default();
        config.timeout_ms = 50;
        assert!(config.validate().unwrap_err().contains("超时时间"));
    }
}
