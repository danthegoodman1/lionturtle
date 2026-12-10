pub mod backup;
pub mod error;
pub mod sim;
pub mod storage;
pub mod types;

mod arena;
mod blob;
mod bloom;
mod db;
mod memtable;
mod page;
mod pagestore;
mod rangedel;
mod tree;
mod wal;

pub use backup::{Backup, BackupInfo, BackupOptions};
pub use db::{Db, DbIter, DbStats, Options, Snapshot, StageSecs};
pub use error::{Error, Result};
pub use memtable::MemTableKind;
pub use page::Compression;
pub use tree::{TreeConfig, TreeStats};
pub use types::{Op, OpRef, Value, WriteOp};

/// Whether `TURTLEKV_DEBUG` was set in the process environment, cached once so
/// hot allocator and commit paths never scan `environ` or contend on the
/// global environment lock.
pub(crate) fn debug_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("TURTLEKV_DEBUG").is_some())
}

/// Internal items exposed only for workspace benchmarks and examples.
/// Not part of the public API and subject to change without notice.
#[doc(hidden)]
pub mod internal {
    pub mod arena {
        pub use crate::arena::ChunkPool;
    }
    pub mod memtable {
        pub use crate::memtable::{MemTable, MemTableKind, new_memtable};
    }
    pub mod page {
        pub use crate::page::{EntryRef, PageBuilder};
    }
    pub mod tree {
        pub use crate::tree::{Ctx, TreeConfig, apply_batch, profile, stats, write_tree};
        pub mod io {
            pub use crate::tree::io::{DataPage, PageIo};
        }
    }
}
