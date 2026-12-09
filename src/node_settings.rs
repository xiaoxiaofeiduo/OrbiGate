use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::config::NodeSettings;

#[derive(Clone, Default, Deserialize, Serialize)]
pub(crate) struct SavedSettings {
    pub(crate) active: Option<NodeSettings>,
    pub(crate) pending: Option<NodeSettings>,
    pub(crate) failure: Option<String>,
}

pub(crate) struct NodeControl {
    pub(crate) path: Option<PathBuf>,
    pub(crate) effective: NodeSettings,
    pub(crate) saved: Mutex<SavedSettings>,
}

impl NodeControl {
    pub(crate) fn path() -> Option<PathBuf> {
        std::env::var_os("ORBIGATE_NODE_STATE_DIR")
            .filter(|value| !value.is_empty())
            .map(|directory| PathBuf::from(directory).join("node-settings.json"))
    }

    pub(crate) fn read(path: &Path) -> io::Result<SavedSettings> {
        match fs::read(path) {
            Ok(content) => serde_json::from_slice(&content).map_err(io::Error::other),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(SavedSettings::default()),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn write(path: &Path, settings: &SavedSettings) -> io::Result<()> {
        let directory = path
            .parent()
            .ok_or_else(|| io::Error::other("missing node state directory"))?;
        fs::create_dir_all(directory)?;
        let temporary = directory.join(format!(".node-settings-{}.tmp", Uuid::new_v4()));
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary)?;
        let result = (|| {
            serde_json::to_writer(&mut file, settings).map_err(io::Error::other)?;
            file.write_all(b"\n")?;
            file.sync_all()?;
            fs::rename(&temporary, path)
        })();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result
    }
}
