use std::future::Future;
use std::time::SystemTime;

use crate::{DirCache, DirMetadata, Listing, Result};

/// In-flight state of a directory whose subtree has not yet finished.
///
/// Stored in [`NodeSlab`] and freed immediately once its subtree completes.
struct DirNode<T> {
    /// Index of the parent directory node in [`NodeSlab`] for bottom-up
    /// roll-up (`None` only for the root directory `""`).
    parent: Option<usize>,
    key: String,
    meta: DirMetadata,
    own_created_at: Option<SystemTime>,
    own_modified_at: Option<SystemTime>,
    /// Number of unfinished pending/in-flight items under this directory; used
    /// to decide when the current directory and its entire subtree have been
    /// iterated through (reaches `0`) so the node can be emitted and freed.
    remaining_children: usize,
    /// What `on_listing` returned for this directory, handed to `on_dir` with
    /// its final metadata; `T::default()` until the directory is listed.
    attached: T,
}

#[derive(Default)]
struct NodeSlab<T> {
    slots: Vec<Option<DirNode<T>>>,
    free: Vec<usize>,
}

impl<T> NodeSlab<T> {
    fn insert(&mut self, node: DirNode<T>) -> usize {
        match self.free.pop() {
            Some(id) => {
                self.slots[id] = Some(node);
                id
            }
            None => {
                self.slots.push(Some(node));
                self.slots.len() - 1
            }
        }
    }

    fn get_mut(&mut self, id: usize) -> &mut DirNode<T> {
        self.slots[id].as_mut().expect("live node")
    }

    fn remove(&mut self, id: usize) -> DirNode<T> {
        self.free.push(id);
        self.slots[id].take().expect("live node")
    }
}

pub(super) struct PendingDir {
    target_idx: usize,
    pub(super) key: String,
    pub(super) path: String,
}

fn join_key(parent_key: &str, name: &str) -> String {
    if parent_key.is_empty() {
        name.to_owned()
    } else {
        format!("{parent_key}/{name}")
    }
}

pub(super) struct WalkState<T> {
    slab: NodeSlab<T>,
    pub(super) stack: Vec<PendingDir>,
    pub(super) root_meta: Option<DirMetadata>,
}

impl<T: Default> WalkState<T> {
    pub(super) fn new(root: String) -> Self {
        let mut slab = NodeSlab::default();
        let root_id = slab.insert(DirNode {
            parent: None,
            key: String::new(),
            meta: DirMetadata::default(),
            own_created_at: None,
            own_modified_at: None,
            remaining_children: 1,
            attached: T::default(),
        });
        Self {
            slab,
            stack: vec![PendingDir {
                target_idx: root_id,
                key: String::new(),
                path: root,
            }],
            root_meta: None,
        }
    }

    pub(super) fn record_listing(
        &mut self,
        dir: PendingDir,
        listing: Listing,
        attached: T,
    ) -> Option<usize> {
        let node = self.slab.get_mut(dir.target_idx);
        node.attached = attached;
        node.meta += listing.files;
        node.own_created_at = listing.created_at;
        node.own_modified_at = listing.modified_at;
        node.remaining_children += listing.subdirs.len();
        node.remaining_children -= 1;

        for subdir in listing.subdirs.into_iter().rev() {
            let name = subdir.rsplit('/').next().unwrap_or_default();
            let child_key = join_key(&dir.key, name);
            let child_id = self.slab.insert(DirNode {
                parent: Some(dir.target_idx),
                key: child_key.clone(),
                meta: DirMetadata::default(),
                own_created_at: None,
                own_modified_at: None,
                remaining_children: 1,
                attached: T::default(),
            });
            self.stack.push(PendingDir {
                target_idx: child_id,
                key: child_key,
                path: subdir,
            });
        }

        (self.slab.get_mut(dir.target_idx).remaining_children == 0).then_some(dir.target_idx)
    }

    pub(super) async fn record_cached<F, Fut>(
        &mut self,
        dir: PendingDir,
        cached: DirMetadata,
        cache: Option<&dyn DirCache>,
        on_dir: &mut F,
    ) -> Result<Option<usize>>
    where
        F: FnMut(String, DirMetadata, T) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let node = self.slab.get_mut(dir.target_idx);
        node.own_created_at = cached.created_at;
        node.own_modified_at = cached.modified_at;
        node.meta += cached;
        node.remaining_children -= 1;
        let ready = (node.remaining_children == 0).then_some(dir.target_idx);

        if let Some(cache) = cache {
            for (desc_key, desc_meta) in cache.descendants(&dir.key) {
                on_dir(desc_key, desc_meta, T::default()).await?;
            }
        }
        Ok(ready)
    }

    pub(super) async fn propagate_up<F, Fut>(&mut self, mut id: usize, on_dir: &mut F) -> Result<()>
    where
        F: FnMut(String, DirMetadata, T) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        loop {
            let node = self.slab.remove(id);
            let raw_meta = node.meta;
            let mut final_meta = raw_meta.clone();
            final_meta.created_at = node.own_created_at.or(final_meta.created_at);
            final_meta.modified_at = node.own_modified_at.or(final_meta.modified_at);
            match node.parent {
                Some(p) => {
                    on_dir(node.key, final_meta, node.attached).await?;
                    let parent = self.slab.get_mut(p);
                    parent.meta += raw_meta;
                    parent.remaining_children -= 1;
                    if parent.remaining_children > 0 {
                        break;
                    }
                    id = p;
                }
                None => {
                    on_dir(node.key, final_meta.clone(), node.attached).await?;
                    self.root_meta = Some(final_meta);
                    break;
                }
            }
        }
        Ok(())
    }
}
