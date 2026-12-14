use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::config::sinks::{
    valid_sink_id, validate_influx_url, validate_iotdb_url, validate_redis_url, NamedSink,
    SinkBackend, MAX_SINKS,
};
use crate::infrastructure::wal::{
    capacity,
    cursor::read_cursor,
    journal::Journal,
    recover::{last_valid_offset, validate_committed_offset},
    segment::{
        create_wal_directory, list_segments, parse_segment_id, segment_path, sync_directory,
    },
    subscription::WalSubscription,
    types::WalOptions,
    wal::{Recovery, Wal},
};

const INVENTORY: &str = "sinks.inventory.json";
const INVENTORY_TMP: &str = "sinks.inventory.json.tmp";
const ROOT_LOCK: &str = ".journal.lock";
const INVENTORY_LIMIT: usize = 64 * 1024;
const MQTT_SUBSCRIPTIONS: [&str; 2] = [".mqtt-subscriptions.0.json", ".mqtt-subscriptions.1.json"];

/// Open named journals in configured sink order under a single locked output root.
pub struct OutputJournals {
    pub outputs: Vec<(Wal, WalSubscription)>,
    _root: Journal,
}

impl OutputJournals {
    /// Verifies that every output journal is stopped, recognized, and fully committed.
    ///
    /// This check does not create, recover, or modify journal files.
    ///
    /// # Errors
    /// Returns an error when journal ownership, layout, inventory, or committed state
    /// cannot be proven safe, or when any output record remains pending.
    pub fn check_drained(root: &Path) -> Result<()> {
        let root = prospective_directory(root)?;
        if metadata(&root)?.is_none() {
            return Ok(());
        }

        let mut entries = fs::read_dir(&root)?;
        match entries.next() {
            None => return Ok(()),
            Some(entry) => {
                entry?;
            }
        }

        let _root_lock = lock_existing_journal(&root.join(ROOT_LOCK)).context(
            "candidate output root may still be active or unreadable; settlement is unknown",
        )?;
        let inventory_path = root.join(INVENTORY);
        if metadata(&inventory_path)?.is_none() {
            bail!("candidate output WAL settlement is unknown: output inventory is missing");
        }
        let inventory = read_inventory(&inventory_path)
            .context("candidate output WAL settlement is unknown: inventory is unreadable")?;
        if inventory.owners.is_empty() || !inventory.retiring.is_empty() {
            bail!("candidate output WAL settlement is unknown: inventory is incomplete");
        }

        let mut dirs = BTreeSet::new();
        for entry in fs::read_dir(&root)? {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| anyhow::anyhow!("non-UTF-8 entry in output root"))?;
            let kind = entry.file_type()?;
            if kind.is_file() {
                if name == INVENTORY_TMP {
                    bail!("candidate output WAL settlement is unknown: inventory update is incomplete");
                }
                if matches!(name.as_str(), ROOT_LOCK | INVENTORY)
                    || MQTT_SUBSCRIPTIONS.contains(&name.as_str())
                {
                    continue;
                }
                if parse_segment_id(&name).is_some()
                    || matches!(name.as_str(), "commit.cursor" | "commit.cursor.tmp")
                {
                    bail!("candidate output WAL settlement is unknown: legacy flat journal found");
                }
                bail!("candidate output WAL settlement is unknown: unexpected output root entry");
            }
            if !kind.is_dir() || !valid_sink_id(&name) {
                bail!(
                    "candidate output WAL settlement is unknown: invalid output journal directory"
                );
            }
            dirs.insert(name);
        }

        let mut journal_locks = Vec::with_capacity(inventory.owners.len());
        for id in inventory.owners.keys() {
            if !dirs.contains(id) {
                bail!(
                    "candidate output WAL settlement is unknown: owned journal '{id}' is missing"
                );
            }
            let dir = root.join(id);
            let files = journal_files(&dir).with_context(|| {
                format!("candidate output WAL settlement is unknown for journal '{id}'")
            })?;
            if files.iter().any(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| {
                        name.ends_with(".tmp") || name.starts_with(".journal-probe-")
                    })
            }) {
                bail!("candidate output WAL settlement is unknown: journal '{id}' has incomplete metadata");
            }
            let lock = lock_existing_journal(&dir.join(ROOT_LOCK))
                .with_context(|| format!("candidate output journal '{id}' may still be active"))?;
            if !settlement_drained(&dir).with_context(|| {
                format!("candidate output WAL settlement is unknown for journal '{id}'")
            })? {
                bail!("candidate output WAL '{id}' has pending records");
            }
            journal_locks.push(lock);
        }
        if dirs.iter().any(|id| !inventory.owners.contains_key(id)) {
            bail!("candidate output WAL settlement is unknown: unowned output journal found");
        }
        Ok(())
    }

    /// Validates replay ownership under the root lock and then starts the WAL writers.
    ///
    /// # Errors
    /// Returns an error for an unsafe layout, changed destination identity, pending
    /// owner removal, a journal ownership conflict, or a recovery failure.
    pub async fn open(
        root: PathBuf,
        quarantine: PathBuf,
        sinks: &[NamedSink],
        segment_bytes: u64,
        queue_capacity: usize,
    ) -> Result<Self> {
        let sinks = sinks.to_vec();
        tokio::task::spawn_blocking(move || {
            Self::open_blocking(&root, &quarantine, &sinks, segment_bytes, queue_capacity)
        })
        .await
        .context("output journal startup task failed")?
    }

    fn open_blocking(
        root: &Path,
        quarantine: &Path,
        sinks: &[NamedSink],
        segment_bytes: u64,
        queue_capacity: usize,
    ) -> Result<Self> {
        let root = prospective_directory(root)?;
        let quarantine = prospective_directory(quarantine)?;
        if path_contains(&root, &quarantine)
            || path_contains(&quarantine, &root)
            || filesystem_alias(&root, &quarantine)?
        {
            bail!("WAL_DIR and QUARANTINE_DIR must be separate, non-nested directories");
        }
        if !(1..=MAX_SINKS).contains(&sinks.len()) || queue_capacity == 0 {
            bail!("invalid output sink count or WAL writer queue capacity");
        }
        let mut desired = BTreeMap::new();
        for sink in sinks {
            if !valid_sink_id(&sink.id)
                || desired
                    .insert(sink.id.clone(), ReplayIdentity::try_from(&sink.backend)?)
                    .is_some()
            {
                bail!("invalid or duplicate output sink ID");
            }
            capacity::validate_limit("wal_max_bytes", sink.wal_max_bytes, segment_bytes)?;
        }

        let root_lock = root.join(ROOT_LOCK);
        if let Some(metadata) = metadata(&root_lock)? {
            if !metadata.is_file() {
                bail!("invalid output root lock file");
            }
        }
        create_wal_directory(&root)?;
        let root_owner = Journal::lock(root.clone())?;
        let mut journals = reconcile(&root, desired, sinks)?;
        let mut outputs = Vec::with_capacity(sinks.len());
        for sink in sinks {
            let (journal, recovery) = journals
                .remove(&sink.id)
                .context("missing owned sink journal")?;
            let options = WalOptions {
                dir: journal.dir().to_owned(),
                segment_bytes,
                queue_capacity,
                max_bytes: sink.wal_max_bytes,
            };
            outputs.push(Wal::recover(options, journal, recovery)?);
        }
        Ok(Self {
            outputs,
            _root: root_owner,
        })
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "backend", rename_all = "snake_case", deny_unknown_fields)]
enum ReplayIdentity {
    Influx {
        endpoint: String,
        org: String,
        payload_version: u32,
        precision: String,
    },
    Mqtt {
        host: String,
        port: u16,
        client_id: String,
        payload_version: u32,
        qos: u8,
        retain: bool,
    },
    Redis {
        endpoint: String,
        payload_version: u32,
        command: String,
    },
    Kafka {
        bootstrap_servers: String,
        security_protocol: String,
        sasl_mechanism: Option<String>,
        tls_ca_path: Option<String>,
        payload_version: u32,
        delivery_policy: String,
    },
    Iotdb {
        endpoint: String,
        database: String,
        payload_version: u32,
        api: String,
    },
}

impl TryFrom<&SinkBackend> for ReplayIdentity {
    type Error = anyhow::Error;

    fn try_from(backend: &SinkBackend) -> Result<Self> {
        match backend {
            SinkBackend::Influx { url, org, .. } => {
                validate_influx_url(url)?;
                Ok(Self::Influx {
                    endpoint: url.as_str().trim_end_matches('/').to_owned(),
                    org: org.clone(),
                    payload_version: 1,
                    precision: "ms".to_owned(),
                })
            }
            SinkBackend::Mqtt {
                connection,
                client_id,
            } => Ok(Self::Mqtt {
                host: connection.host.to_ascii_lowercase(),
                port: connection.port,
                client_id: client_id.clone(),
                payload_version: 1,
                qos: 1,
                retain: false,
            }),
            SinkBackend::Redis { connection } => {
                validate_redis_url(&connection.url)?;
                Ok(Self::Redis {
                    endpoint: connection.url.as_str().to_ascii_lowercase(),
                    payload_version: 1,
                    command: "XADD".to_owned(),
                })
            }
            SinkBackend::Kafka { connection, .. } => {
                crate::config::sinks::validate_kafka_bootstrap_servers(
                    &connection.bootstrap_servers,
                )?;
                Ok(Self::Kafka {
                    bootstrap_servers: connection.bootstrap_servers.to_ascii_lowercase(),
                    security_protocol: connection.security_protocol.as_str().to_owned(),
                    sasl_mechanism: connection
                        .sasl_mechanism
                        .map(|mechanism| mechanism.as_str().to_owned()),
                    tls_ca_path: connection
                        .tls_ca_path
                        .as_ref()
                        .map(|path| path.to_string_lossy().into_owned()),
                    payload_version: 1,
                    delivery_policy: "acks-all-idempotent".to_owned(),
                })
            }
            SinkBackend::Iotdb { connection } => {
                validate_iotdb_url(
                    &connection.url,
                    connection.username.is_some() || connection.password.is_some(),
                    connection.tls_ca_path.is_some(),
                )?;
                crate::config::routes::validate_iotdb_identifier(
                    &connection.database,
                    "IoTDB database",
                )?;
                Ok(Self::Iotdb {
                    endpoint: connection.url.as_str().trim_end_matches('/').to_owned(),
                    database: connection.database.clone(),
                    payload_version: 1,
                    api: "table-rest-v1".to_owned(),
                })
            }
        }
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Inventory {
    version: u32,
    owners: BTreeMap<String, ReplayIdentity>,
    retiring: BTreeSet<String>,
}

fn reconcile(
    root: &Path,
    desired: BTreeMap<String, ReplayIdentity>,
    sinks: &[NamedSink],
) -> Result<BTreeMap<String, (Journal, Recovery)>> {
    let inventory_path = root.join(INVENTORY);
    let present = metadata(&inventory_path)?.is_some();
    let mut existing = read_inventory(&inventory_path)?;
    let mut dirs = BTreeSet::new();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| anyhow::anyhow!("non-UTF-8 entry in output root"))?;
        let kind = entry.file_type()?;
        if kind.is_file()
            && (matches!(name.as_str(), ROOT_LOCK | INVENTORY | INVENTORY_TMP)
                || (present && MQTT_SUBSCRIPTIONS.contains(&name.as_str())))
        {
            continue;
        }
        if kind.is_file()
            && (parse_segment_id(&name).is_some()
                || matches!(name.as_str(), "commit.cursor" | "commit.cursor.tmp"))
        {
            bail!("pre-cutover flat output WAL; drain and stop the previous binary and select a separate output root");
        }
        if !kind.is_dir()
            || metadata(&entry.path())?.is_some_and(|meta| meta.file_type().is_symlink())
        {
            bail!("unexpected entry in output root");
        }
        let owned = existing.owners.contains_key(&name);
        if !owned && (!desired.contains_key(&name) || fs::read_dir(entry.path())?.next().is_some())
        {
            bail!("unowned output journal '{name}'");
        }
        if owned {
            journal_files(&entry.path())?;
        }
        dirs.insert(name);
    }
    for (id, identity) in &existing.owners {
        if existing.retiring.contains(id) {
            continue;
        }
        if !dirs.contains(id) {
            bail!("owned output journal '{id}' is missing");
        }
        if desired.get(id).is_some_and(|next| next != identity) {
            bail!("replay identity changed for sink '{id}'; drain under the original configuration before removing it");
        }
    }

    // Secure all existing journals before inspecting drained removals or starting any recovery.
    let mut locks = BTreeMap::new();
    for id in existing.owners.keys().filter(|id| dirs.contains(*id)) {
        locks.insert(id.clone(), Journal::lock(root.join(id))?);
    }
    let mut plans = BTreeMap::new();
    for sink in sinks {
        if !existing.retiring.contains(&sink.id) {
            if let Some(journal) = locks.remove(&sink.id) {
                journal.check_capabilities()?;
                let recovery = Wal::inspect(&journal, sink.wal_max_bytes, true)?;
                plans.insert(sink.id.clone(), (journal, recovery));
            }
        }
    }
    let mut retirement = existing.retiring.clone();
    for id in existing.owners.keys() {
        if !desired.contains_key(id) && !retirement.contains(id) {
            if !drained(&root.join(id))? {
                bail!("cannot remove sink '{id}' with pending output; keep it configured to drain");
            }
            retirement.insert(id.clone());
        }
    }
    let next = Inventory {
        version: 1,
        owners: desired,
        retiring: BTreeSet::new(),
    };
    let next_data = inventory_bytes(&next)?;
    if retirement != existing.retiring {
        existing.retiring = retirement;
        write_inventory(root, &inventory_bytes(&existing)?)?;
    }
    if !existing.retiring.is_empty() {
        // A previous process may have replaced the inventory just before its directory sync.
        sync_directory(root)?;
    }
    for id in &existing.retiring {
        let dir = root.join(id);
        drop(locks.remove(id));
        if dirs.remove(id) {
            for file in journal_files(&dir)? {
                fs::remove_file(file)?;
            }
            sync_directory(&dir)?;
            fs::remove_dir(&dir)?;
            sync_directory(root)?;
        }
    }
    if !existing.retiring.is_empty() {
        existing
            .owners
            .retain(|id, _| !existing.retiring.contains(id));
        existing.retiring.clear();
        write_inventory(root, &inventory_bytes(&existing)?)?;
    }

    for id in next.owners.keys().filter(|id| !dirs.contains(*id)) {
        fs::create_dir(root.join(id))?;
    }
    // Adopt only empty initialization remnants. Publish ownership before adding journal files.
    sync_directory(root)?;
    if !present || existing != next {
        write_inventory(root, &next_data)?;
    } else if metadata(&root.join(INVENTORY_TMP))?.is_some() {
        fs::remove_file(root.join(INVENTORY_TMP))?;
        sync_directory(root)?;
    }
    for sink in sinks {
        if !plans.contains_key(&sink.id) {
            let journal = Journal::open(root.join(&sink.id))?;
            let recovery = Wal::inspect(&journal, sink.wal_max_bytes, true)?;
            plans.insert(sink.id.clone(), (journal, recovery));
        }
    }
    Ok(plans)
}

fn read_inventory(path: &Path) -> Result<Inventory> {
    let Some(info) = metadata(path)? else {
        return Ok(Inventory {
            version: 1,
            owners: BTreeMap::new(),
            retiring: BTreeSet::new(),
        });
    };
    if !info.is_file() || info.len() > INVENTORY_LIMIT as u64 {
        bail!("invalid output inventory metadata");
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(INVENTORY_LIMIT as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > INVENTORY_LIMIT {
        bail!("output inventory exceeds its size limit");
    }
    let saved: Inventory =
        serde_json::from_slice(&bytes).map_err(|_| anyhow::anyhow!("invalid output inventory"))?;
    if saved.version != 1
        || saved.owners.len() > MAX_SINKS
        || saved.owners.keys().any(|id| !valid_sink_id(id))
        || saved
            .retiring
            .iter()
            .any(|id| !saved.owners.contains_key(id))
    {
        bail!("unsupported output inventory layout");
    }
    Ok(saved)
}

fn inventory_bytes(inventory: &Inventory) -> Result<Vec<u8>> {
    let data = serde_json::to_vec(inventory)?;
    if data.len() > INVENTORY_LIMIT {
        bail!("output inventory exceeds its size limit");
    }
    Ok(data)
}

fn write_inventory(root: &Path, data: &[u8]) -> Result<()> {
    let tmp = root.join(INVENTORY_TMP);
    if metadata(&tmp)?.is_some() {
        fs::remove_file(&tmp)?;
    }
    let mut file = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
    file.write_all(data)?;
    file.sync_all()?;
    drop(file);
    fs::rename(tmp, root.join(INVENTORY))?;
    sync_directory(root)?;
    Ok(())
}

fn journal_files(dir: &Path) -> Result<Vec<PathBuf>> {
    fs::read_dir(dir)?
        .map(|entry| {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_str().context("non-UTF-8 entry in sink journal")?;
            let probe = name.starts_with(".journal-probe-")
                && (name.ends_with(".tmp") || name.ends_with(".renamed"));
            if !entry.file_type()?.is_file()
                || !(matches!(name, ROOT_LOCK | "commit.cursor" | "commit.cursor.tmp")
                    || parse_segment_id(name).is_some()
                    || probe)
            {
                bail!("unexpected entry in sink journal");
            }
            Ok(entry.path())
        })
        .collect()
}

fn lock_existing_journal(path: &Path) -> Result<File> {
    if !metadata(path)?.is_some_and(|info| info.is_file()) {
        bail!(
            "journal lock is missing or is not a regular file: {}",
            path.display()
        );
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .with_context(|| format!("opening existing journal lock {}", path.display()))?;
    fs4::FileExt::try_lock(&lock)
        .with_context(|| format!("acquiring exclusive journal lock {}", path.display()))?;
    Ok(lock)
}

fn drained(dir: &Path) -> Result<bool> {
    drained_with_complete_segments(dir, false)
}

fn settlement_drained(dir: &Path) -> Result<bool> {
    drained_with_complete_segments(dir, true)
}

fn drained_with_complete_segments(dir: &Path, require_complete_segments: bool) -> Result<bool> {
    let segments = list_segments(dir)?;
    if require_complete_segments {
        if segments.is_empty() {
            bail!("drained check found no WAL segments");
        }
        if segments
            .windows(2)
            .any(|pair| pair[0].checked_add(1) != Some(pair[1]))
        {
            bail!("drained check found a gap between WAL segments");
        }
    }
    let cursor = read_cursor(dir)?;
    if let Some(cursor) = cursor {
        if segments.binary_search(&cursor.segment_id).is_err() {
            bail!("drained check found a cursor pointing to a missing segment");
        }
        validate_committed_offset(&segment_path(dir, cursor.segment_id), cursor.byte_offset)?;
    }
    for (index, id) in segments.iter().enumerate() {
        if cursor.is_some_and(|pos| *id < pos.segment_id) {
            continue;
        }
        let path = segment_path(dir, *id);
        let tail = last_valid_offset(&path)?;
        if (require_complete_segments || index + 1 < segments.len())
            && tail != fs::metadata(&path)?.len()
        {
            bail!("drained check found an incomplete WAL segment");
        }
        let committed = cursor
            .filter(|pos| *id == pos.segment_id)
            .map_or(0, |pos| pos.byte_offset);
        if tail != committed {
            return Ok(false);
        }
    }
    Ok(true)
}

fn metadata(path: &Path) -> Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(info) => Ok(Some(info)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn prospective_directory(path: &Path) -> Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut existing = None;
    for parent in absolute.ancestors() {
        if let Some(info) = metadata(parent)? {
            if !info.is_dir() {
                bail!("journal path contains a symlink or a non-directory entry");
            }
            existing.get_or_insert(parent);
        }
    }
    let existing = existing.context("journal directory has no existing ancestor")?;
    let mut resolved = fs::canonicalize(existing)?;
    for part in absolute.strip_prefix(existing)?.components() {
        match part {
            std::path::Component::Normal(name) => resolved.push(name),
            std::path::Component::ParentDir => {
                resolved.pop();
            }
            _ => {}
        }
    }
    Ok(resolved)
}

fn path_contains(parent: &Path, child: &Path) -> bool {
    #[cfg(windows)]
    {
        let parent = parent.as_os_str().to_string_lossy().to_uppercase();
        let child = child.as_os_str().to_string_lossy().to_uppercase();
        Path::new(&child).starts_with(Path::new(&parent))
    }
    #[cfg(not(windows))]
    {
        child.starts_with(parent)
    }
}

#[cfg(unix)]
fn filesystem_alias(left: &Path, right: &Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;

    // Container bind mounts can give the same directory different canonical paths.
    let mut right_ancestors = Vec::new();
    for ancestor in right.ancestors() {
        if let Some(info) = metadata(ancestor)? {
            right_ancestors.push((info.dev(), info.ino(), right.strip_prefix(ancestor)?));
        }
    }
    for ancestor in left.ancestors() {
        if let Some(info) = metadata(ancestor)? {
            let suffix = left.strip_prefix(ancestor)?;
            if right_ancestors.iter().any(|(device, inode, other)| {
                (info.dev(), info.ino()) == (*device, *inode)
                    && (suffix.starts_with(other) || other.starts_with(suffix))
            }) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

#[cfg(not(unix))]
fn filesystem_alias(_left: &Path, _right: &Path) -> Result<bool> {
    Ok(false)
}
