use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::ArchivedExchange;

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", content = "record", rename_all = "snake_case")]
pub enum PendingWrite {
    Log(Value),
    Exchange(ArchivedExchange),
}

pub struct RecoverySpool {
    directory: PathBuf,
    used: Mutex<u64>,
    limit: u64,
}

fn key(queue: &str, id: &str) -> io::Result<String> {
    let id = Uuid::parse_str(id).map_err(io::Error::other)?;
    Ok(format!("{queue}-{id}.pending"))
}

impl PendingWrite {
    pub fn identity(&self) -> (&'static str, Option<&str>) {
        match self {
            Self::Log(record) => ("log", record["request_id"].as_str()),
            Self::Exchange(exchange) => ("exchange", Some(&exchange.request_id)),
        }
    }
}

impl RecoverySpool {
    pub fn bytes_used(&self) -> u64 {
        *self.used.lock().unwrap()
    }

    pub fn open(directory: PathBuf, limit: u64) -> io::Result<Self> {
        let mut options = DirBuilder::new();
        options.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            options.mode(0o700);
        }
        options.create(&directory)?;
        let mut used = 0u64;
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let path = entry.path();
            match path.extension().and_then(|ext| ext.to_str()) {
                Some("pending" | "corrupt") => used = used.saturating_add(entry.metadata()?.len()),
                Some("tmp") => fs::remove_file(path)?,
                _ => {}
            }
        }
        Ok(Self {
            directory,
            used: Mutex::new(used),
            limit,
        })
    }

    pub fn enqueue(&self, entry: &PendingWrite) -> io::Result<()> {
        let (queue, id) = entry.identity();
        let path = self.directory.join(key(
            queue,
            id.ok_or_else(|| io::Error::other("missing request ID"))?,
        )?);
        let data = serde_json::to_vec(entry).map_err(io::Error::other)?;
        let mut used = self.used.lock().unwrap();
        if path.try_exists()? {
            return Ok(());
        }
        if used.saturating_add(data.len() as u64) > self.limit {
            return Err(io::Error::other("recovery spool is full"));
        }
        let temporary = self.directory.join(format!(".{}.tmp", Uuid::new_v4()));
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let result = (|| {
            let mut file = options.open(&temporary)?;
            file.write_all(&data)?;
            file.sync_all()?;
            fs::rename(&temporary, path)?;
            *used += data.len() as u64;
            #[cfg(unix)]
            File::open(&self.directory)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result
    }

    pub fn contains_exchange(&self, id: Uuid) -> bool {
        self.directory
            .join(format!("exchange-{id}.pending"))
            .exists()
    }

    pub fn acknowledge(&self, queue: &str, id: &str) -> io::Result<()> {
        let path = self.directory.join(key(queue, id)?);
        let mut used = self.used.lock().unwrap();
        match fs::metadata(&path) {
            Ok(metadata) => {
                fs::remove_file(path)?;
                *used = used.saturating_sub(metadata.len());
                Ok(())
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub fn quarantine(&self, queue: &str, id: &str) -> io::Result<()> {
        let path = self.directory.join(key(queue, id)?);
        let _used = self.used.lock().unwrap();
        match fs::rename(&path, path.with_extension("corrupt")) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }

    pub fn records(&self, limit: usize) -> io::Result<Vec<PendingWrite>> {
        let mut records = Vec::new();
        for path in fs::read_dir(&self.directory)? {
            let path = path?.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("pending") {
                continue;
            }
            let content = match fs::read(&path) {
                Ok(content) => content,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            match serde_json::from_slice::<PendingWrite>(&content) {
                Ok(record) if matches_path(&record, &path) => records.push(record),
                _ => {
                    tracing::error!(file = ?path.file_name(), "Invalid recovery record retained for inspection");
                    let _ = fs::rename(&path, path.with_extension("corrupt"));
                }
            }
            if records.len() >= limit {
                break;
            }
        }
        Ok(records)
    }
}

fn matches_path(record: &PendingWrite, path: &Path) -> bool {
    let (queue, id) = record.identity();
    id.and_then(|id| key(queue, id).ok())
        .is_some_and(|name| path.file_name().is_some_and(|file| file == name.as_str()))
}
