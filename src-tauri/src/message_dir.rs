use std::cmp::Ordering;
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::fs;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::models::{SendTemplate, MAX_TEMPLATES};
use crate::template::PreparedTemplate;

pub const MAX_MESSAGE_FILES: usize = MAX_TEMPLATES;
pub const MAX_MESSAGE_FILE_BYTES: u64 = 20 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct CachedMessageFile {
    pub modified_ns: u128,
    pub len: u64,
    pub content: String,
}

pub type MessageDirCache = Mutex<HashMap<PathBuf, CachedMessageFile>>;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageDirFile {
    pub file_name: String,
    pub path: String,
    pub content: String,
    pub modified_ms: Option<u64>,
    pub bytes: usize,
    pub from_cache: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageDirSnapshot {
    pub path: String,
    pub files: Vec<MessageDirFile>,
    pub revision: String,
    pub scanned_at_ms: i64,
    pub cached_files: usize,
    pub loaded_files: usize,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WriteMessageAck {
    pub file_name: String,
    pub modified_ms: Option<u64>,
    pub bytes: usize,
}

fn modified_time(meta: &fs::Metadata, file_name: &str) -> Result<(u128, Option<u64>), String> {
    let modified = meta
        .modified()
        .map_err(|error| format!("读取报文文件「{file_name}」修改时间失败：{error}"))?;
    let duration = modified
        .duration_since(UNIX_EPOCH)
        .map_err(|error| format!("报文文件「{file_name}」修改时间异常：{error}"))?;
    Ok((duration.as_nanos(), Some(duration.as_millis() as u64)))
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn is_json_name(name: &str) -> bool {
    Path::new(name)
        .extension()
        .and_then(|extension| extension.to_str())
        .map(|extension| extension.eq_ignore_ascii_case("json"))
        .unwrap_or(false)
}

fn natural_order(a: &str, b: &str) -> Ordering {
    let mut left = a.chars().peekable();
    let mut right = b.chars().peekable();

    loop {
        match (left.peek().copied(), right.peek().copied()) {
            (None, None) => break,
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
            (Some(lc), Some(rc)) if lc.is_ascii_digit() && rc.is_ascii_digit() => {
                let mut left_digits = String::new();
                while let Some(c) = left.peek().copied() {
                    if c.is_ascii_digit() {
                        left_digits.push(c);
                        left.next();
                    } else {
                        break;
                    }
                }
                let mut right_digits = String::new();
                while let Some(c) = right.peek().copied() {
                    if c.is_ascii_digit() {
                        right_digits.push(c);
                        right.next();
                    } else {
                        break;
                    }
                }
                let left_trimmed = left_digits.trim_start_matches('0');
                let right_trimmed = right_digits.trim_start_matches('0');
                let cmp = left_trimmed
                    .len()
                    .cmp(&right_trimmed.len())
                    .then_with(|| left_trimmed.cmp(right_trimmed))
                    .then_with(|| left_digits.len().cmp(&right_digits.len()));
                if cmp != Ordering::Equal {
                    return cmp;
                }
            }
            (Some(lc), Some(rc)) => {
                left.next();
                right.next();
                let lc_lower: String = lc.to_lowercase().collect();
                let rc_lower: String = rc.to_lowercase().collect();
                let cmp = lc_lower.cmp(&rc_lower);
                if cmp != Ordering::Equal {
                    return cmp;
                }
            }
        }
    }

    a.cmp(b)
}

fn file_stem(file_name: &str) -> String {
    let lower = file_name.to_ascii_lowercase();
    if let Some(stem) = lower.strip_suffix(".json") {
        if !stem.is_empty() {
            return file_name[..stem.len()].to_string();
        }
    }
    file_name.to_string()
}

fn validate_write_file_name(file_name: &str) -> Result<(), String> {
    if file_name.trim().is_empty() || file_name.len() > 255 {
        return Err("报文文件名不能为空，且不能超过 255 字节".to_string());
    }
    if file_name.starts_with('.')
        || file_name == "."
        || file_name == ".."
        || file_name.contains(['/', '\\', '\0'])
        || file_name.chars().any(|c| c.is_control())
    {
        return Err("报文文件名不合法：不允许路径分隔符、隐藏文件名或控制字符".to_string());
    }
    if !is_json_name(file_name) {
        return Err("只允许写入 .json 报文文件".to_string());
    }
    #[cfg(windows)]
    if file_name
        .chars()
        .any(|c| matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*'))
    {
        return Err("报文文件名包含 Windows 不允许的字符".to_string());
    }
    let mut components = Path::new(file_name).components();
    match (components.next(), components.next()) {
        (Some(std::path::Component::Normal(_)), None) => Ok(()),
        _ => Err("报文文件名不合法，只能引用目录内的单个文件".to_string()),
    }
}

/// Scan a directory of `.json` message payloads. Files are returned in natural
/// file-name order and unchanged files are served from the in-memory cache.
pub fn scan_message_dir(
    dir_path: &str,
    cache: &MessageDirCache,
    force: bool,
) -> Result<MessageDirSnapshot, String> {
    let dir = Path::new(dir_path);
    let display_path = dir_path.to_string();
    if !dir.is_dir() {
        return Err(format!("报文目录不存在或不是目录：{display_path}"));
    }
    let read_dir = fs::read_dir(dir)
        .map_err(|error| format!("读取报文目录失败（{display_path}）：{error}"))?;

    let mut candidates: Vec<(String, PathBuf)> = Vec::new();
    for entry in read_dir {
        let entry = entry.map_err(|error| format!("遍历报文目录失败：{error}"))?;
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if name.starts_with('.') || !is_json_name(&name) {
            continue;
        }
        let file_type = entry
            .file_type()
            .map_err(|error| format!("读取报文文件类型失败（{name}）：{error}"))?;
        if !file_type.is_file() {
            continue;
        }
        candidates.push((name, entry.path()));
    }

    if candidates.is_empty() {
        return Err(format!(
            "目录中没有 .json 报文文件：{display_path}（请将报文保存为 .json 文件放到该目录）"
        ));
    }
    if candidates.len() > MAX_MESSAGE_FILES {
        return Err(format!(
            "目录内最多支持 {MAX_MESSAGE_FILES} 个 .json 报文文件（当前发现 {} 个）",
            candidates.len()
        ));
    }

    candidates.sort_by(|left, right| natural_order(&left.0, &right.0));

    let mut files: Vec<MessageDirFile> = Vec::with_capacity(candidates.len());
    let mut cached_files = 0usize;
    let mut loaded_files = 0usize;
    let mut hasher = DefaultHasher::new();
    let mut cache_guard = cache
        .lock()
        .map_err(|_| "报文目录缓存状态已损坏，请重启应用".to_string())?;

    for (file_name, path) in candidates {
        let meta = fs::metadata(&path)
            .map_err(|error| format!("读取报文文件信息失败（{file_name}）：{error}"))?;
        if meta.len() > MAX_MESSAGE_FILE_BYTES {
            return Err(format!(
                "报文文件「{file_name}」过大（{} MB，单文件上限 {} MB）",
                meta.len() / 1024 / 1024,
                MAX_MESSAGE_FILE_BYTES / 1024 / 1024
            ));
        }
        let (modified_ns, modified_ms) = modified_time(&meta, &file_name)?;
        let key = fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
        let cached = cache_guard.get(&key).and_then(|entry| {
            if !force && entry.modified_ns == modified_ns && entry.len == meta.len() {
                Some(entry.content.clone())
            } else {
                None
            }
        });

        let (content, was_cached) = match cached {
            Some(content) => {
                cached_files += 1;
                (content, true)
            }
            None => {
                let bytes = fs::read(&path)
                    .map_err(|error| format!("读取报文文件失败（{file_name}）：{error}"))?;
                let text = String::from_utf8(bytes).map_err(|error| {
                    format!("报文文件「{file_name}」不是有效的 UTF-8 文本：{error}")
                })?;
                loaded_files += 1;
                let text = text.strip_prefix('\u{feff}').unwrap_or(&text).to_string();
                cache_guard.insert(
                    key,
                    CachedMessageFile {
                        modified_ns,
                        len: meta.len(),
                        content: text.clone(),
                    },
                );
                (text, false)
            }
        };

        let bytes = content.len();
        file_name.hash(&mut hasher);
        modified_ns.hash(&mut hasher);
        meta.len().hash(&mut hasher);

        files.push(MessageDirFile {
            file_name,
            path: path.to_string_lossy().to_string(),
            content,
            modified_ms,
            bytes,
            from_cache: was_cached,
        });
    }

    let revision = format!("{:016x}", hasher.finish());
    Ok(MessageDirSnapshot {
        path: display_path,
        files,
        revision,
        scanned_at_ms: now_ms(),
        cached_files,
        loaded_files,
    })
}

/// Validate and atomically write edited content back to one existing file in
/// the configured directory. The in-memory cache is refreshed so the next scan
/// does not have to read the file from disk again.
pub fn write_message_file(
    dir_path: &str,
    file_name: &str,
    content: &str,
    cache: &MessageDirCache,
) -> Result<WriteMessageAck, String> {
    validate_write_file_name(file_name)?;
    let dir = Path::new(dir_path);
    if !dir.is_dir() {
        return Err(format!("报文目录不存在或不是目录：{dir_path}"));
    }

    let template = SendTemplate {
        name: file_stem(file_name),
        content: content.to_string(),
    };
    PreparedTemplate::prepare(&template, 0)?;

    let target = dir.join(file_name);
    if !target.is_file() {
        return Err(format!(
            "报文文件「{file_name}」不存在（目录模式下不自动创建新文件）"
        ));
    }

    let bytes = content.as_bytes();
    if bytes.len() as u64 > MAX_MESSAGE_FILE_BYTES {
        return Err(format!(
            "报文内容过大（{} MB，单文件上限 {} MB）",
            bytes.len() / 1024 / 1024,
            MAX_MESSAGE_FILE_BYTES / 1024 / 1024
        ));
    }

    let temp_path = dir.join(format!(".{file_name}.kafka-forge.tmp"));
    fs::write(&temp_path, bytes)
        .map_err(|error| format!("写入报文临时文件失败（{file_name}）：{error}"))?;
    if let Err(error) = fs::rename(&temp_path, &target) {
        let _ = fs::remove_file(&temp_path);
        return Err(format!("保存报文文件失败（{file_name}）：{error}"));
    }

    let meta = fs::metadata(&target)
        .map_err(|error| format!("读取已保存报文信息失败（{file_name}）：{error}"))?;
    let (modified_ns, modified_ms) = modified_time(&meta, file_name)?;
    let len = meta.len();
    let key = fs::canonicalize(&target).unwrap_or_else(|_| target.clone());
    if let Ok(mut guard) = cache.lock() {
        guard.insert(
            key,
            CachedMessageFile {
                modified_ns,
                len,
                content: content.to_string(),
            },
        );
    }

    Ok(WriteMessageAck {
        file_name: file_name.to_string(),
        modified_ms,
        bytes: len as usize,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

    struct TestDir {
        path: PathBuf,
    }

    impl TestDir {
        fn new(label: &str) -> Self {
            let unique = format!(
                "kafka-forge-msgdir-{label}-{}-{}-{}",
                std::process::id(),
                now_ms(),
                TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
            );
            let path = std::env::temp_dir().join(unique);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn write(&self, name: &str, content: &str) {
            fs::write(self.path.join(name), content.as_bytes()).unwrap();
        }

        fn path_str(&self) -> String {
            self.path.to_string_lossy().to_string()
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    #[test]
    fn scan_orders_naturally_and_uses_cache() {
        let dir = TestDir::new("order");
        dir.write("10.json", r#"{"n":10}"#);
        dir.write("2.json", r#"{"n":2}"#);
        dir.write("1.json", r#"{"n":1}"#);
        dir.write("报文10.json", r#"{"n":"报文10"}"#);
        dir.write("报文2.json", r#"{"n":"报文2"}"#);
        dir.write("notes.txt", "ignored");
        dir.write(".hidden.json", r#"{"hidden":true}"#);
        fs::create_dir(dir.path.join("sub.json")).unwrap();
        let cache: MessageDirCache = Mutex::new(HashMap::new());

        let first = scan_message_dir(&dir.path_str(), &cache, false).unwrap();
        let names: Vec<&str> = first.files.iter().map(|file| file.file_name.as_str()).collect();
        assert_eq!(names[0], "1.json");
        assert_eq!(names[1], "2.json");
        assert_eq!(names[2], "10.json");
        assert_eq!(names[3], "报文2.json");
        assert_eq!(names[4], "报文10.json");
        assert_eq!(first.files.len(), 5);
        assert_eq!(first.loaded_files, 5);
        assert_eq!(first.cached_files, 0);
        assert!(first.files.iter().all(|file| !file.from_cache));

        let second = scan_message_dir(&dir.path_str(), &cache, false).unwrap();
        assert_eq!(second.loaded_files, 0);
        assert_eq!(second.cached_files, 5);
        assert!(second.files.iter().all(|file| file.from_cache));
        assert_eq!(second.revision, first.revision);

        let forced = scan_message_dir(&dir.path_str(), &cache, true).unwrap();
        assert_eq!(forced.loaded_files, 5);
        assert_eq!(forced.cached_files, 0);
        assert_eq!(forced.revision, first.revision);
    }

    #[test]
    fn scan_accepts_ninety_second_production_sequence_and_rejects_overflow() {
        let dir = TestDir::new("production-sequence");
        let cache: MessageDirCache = Mutex::new(HashMap::new());
        for index in 0..181 {
            dir.write(&format!("{index:03}.json"), &format!("{{\"frame\":{index}}}"));
        }
        let snapshot = scan_message_dir(&dir.path_str(), &cache, false).unwrap();
        assert_eq!(snapshot.files.len(), 181);
        assert_eq!(snapshot.files.first().unwrap().file_name, "000.json");
        assert_eq!(snapshot.files.last().unwrap().file_name, "180.json");

        for index in 181..=MAX_MESSAGE_FILES {
            dir.write(&format!("{index:03}.json"), "{}");
        }
        let error = scan_message_dir(&dir.path_str(), &cache, false).unwrap_err();
        assert!(error.contains(&format!("最多支持 {MAX_MESSAGE_FILES}")));
    }

    #[test]
    fn scan_detects_changed_file_and_ignores_bom() {
        let dir = TestDir::new("change");
        dir.write("b.json", "\u{feff}{\"value\":1}");
        dir.write("a.json", r#"{"value":1}"#);
        let cache: MessageDirCache = Mutex::new(HashMap::new());

        let first = scan_message_dir(&dir.path_str(), &cache, false).unwrap();
        assert_eq!(first.files[0].file_name, "a.json");
        assert_eq!(first.files[1].content, r#"{"value":1}"#);

        dir.write("b.json", r#"{"value":22222}"#);
        let second = scan_message_dir(&dir.path_str(), &cache, false).unwrap();
        assert_eq!(second.loaded_files, 1);
        assert_eq!(second.cached_files, 1);
        assert_eq!(second.files[1].content, r#"{"value":22222}"#);
        assert_ne!(second.revision, first.revision);
    }

    #[test]
    fn scan_reports_empty_and_missing_directories() {
        let dir = TestDir::new("empty");
        let cache: MessageDirCache = Mutex::new(HashMap::new());
        assert!(scan_message_dir(&dir.path_str(), &cache, false).is_err());

        let missing = dir.path.join("not-here");
        assert!(scan_message_dir(&missing.to_string_lossy(), &cache, false).is_err());
    }

    #[test]
    fn write_updates_file_and_cache() {
        let dir = TestDir::new("write");
        dir.write("报文2.json", r#"{"value":2}"#);
        dir.write("报文1.json", r#"{"value":1}"#);
        let cache: MessageDirCache = Mutex::new(HashMap::new());
        let _ = scan_message_dir(&dir.path_str(), &cache, false).unwrap();

        let new_content = r#"{"value":22,"name":"改过了"}"#;
        let ack = write_message_file(&dir.path_str(), "报文2.json", new_content, &cache).unwrap();
        assert_eq!(ack.file_name, "报文2.json");
        assert_eq!(ack.bytes, new_content.len());
        assert_eq!(fs::read_to_string(dir.path.join("报文2.json")).unwrap(), new_content);
        assert!(!dir.path.join(".报文2.json.kafka-forge.tmp").exists());

        let snapshot = scan_message_dir(&dir.path_str(), &cache, false).unwrap();
        assert_eq!(snapshot.loaded_files, 0);
        assert_eq!(snapshot.cached_files, 2);
        assert_eq!(snapshot.files[1].content, new_content);
        let _ = ack;
    }

    #[test]
    fn write_rejects_bad_file_names_and_invalid_content() {
        let dir = TestDir::new("reject");
        dir.write("ok.json", r#"{"value":1}"#);
        let cache: MessageDirCache = Mutex::new(HashMap::new());

        for bad_name in ["../ok.json", "sub/ok.json", "ok.txt", ".hidden.json", ""] {
            assert!(write_message_file(&dir.path_str(), bad_name, r#"{"value":2}"#, &cache).is_err());
        }
        assert!(write_message_file(&dir.path_str(), "ok.json", "{not json", &cache).is_err());
        assert_eq!(fs::read_to_string(dir.path.join("ok.json")).unwrap(), r#"{"value":1}"#);
        assert!(write_message_file(&dir.path_str(), "missing.json", r#"{"v":1}"#, &cache).is_err());
    }
}
