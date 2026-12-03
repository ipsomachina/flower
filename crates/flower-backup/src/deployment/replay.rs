//! Private replay scratch for one member install. The journal and lock
//! survive a killed installer. Retry reclaims only its own verified images.
use super::{
    Replacement, check_install_support, io_error, publish_directory, sync_dir, write_file,
};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};

pub struct ReplayScratch {
    _lock: File,
    directory: PathBuf,
    images: PathBuf,
}

impl ReplayScratch {
    pub fn open(parent: &Path, plan: &Replacement, member: u64) -> Result<Self, String> {
        check_install_support()?;
        plan.validate()?;
        if !plan.peers.contains_key(&member) {
            return Err("unknown replacement member".into());
        }
        let stem = format!(".flower-replay-{}-{member}", plan.operation);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(parent.join(format!("{stem}.lock")))
            .map_err(io_error)?;
        lock.try_lock()
            .map_err(|e| format!("restore {member} is in progress or lock unavailable: {e}"))?;
        let directory = parent.join(&stem);
        let marker = "plan.sha256";
        if !directory.try_exists().map_err(io_error)? {
            let init = tempfile::Builder::new()
                .prefix(".flower-replay-claim-")
                .tempdir_in(parent)
                .map_err(io_error)?;
            write_file(&init.path().join(marker), plan.plan_digest.as_bytes())?;
            sync_dir(init.path())?;
            publish_directory(init.path(), &directory)?;
            sync_dir(parent)?;
        }
        if !fs::symlink_metadata(&directory)
            .map_err(io_error)?
            .file_type()
            .is_dir()
            || fs::read(directory.join(marker)).map_err(io_error)? != plan.plan_digest.as_bytes()
        {
            return Err(format!(
                "foreign recovery scratch at {}",
                directory.display()
            ));
        }
        let images = directory.join("images");
        if images.try_exists().map_err(io_error)? {
            if !fs::symlink_metadata(&images)
                .map_err(io_error)?
                .file_type()
                .is_dir()
            {
                return Err("unexpected file in replay scratch".into());
            }
            fs::remove_dir_all(&images).map_err(io_error)?;
        }
        fs::create_dir(&images).map_err(io_error)?;
        Ok(Self {
            _lock: lock,
            directory,
            images,
        })
    }
    pub fn path(&self) -> &Path {
        &self.images
    }
    pub fn finish(self) -> Result<(), String> {
        fs::remove_dir_all(self.directory).map_err(io_error)
    }
}
