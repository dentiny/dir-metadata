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
    /// Number of unfinished direct children under this directory; when it
    /// reaches `0`, the directory and its entire subtree are complete and the
    /// node is emitted and freed.
    remaining_children: usize,
    /// What `on_listing` returned for this directory, handed to `on_dir` with
    /// its final metadata.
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

    fn get(&self, id: usize) -> &DirNode<T> {
        self.slots[id].as_ref().expect("live node")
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
    /// Parent's index in `NodeSlab` (`None` only for the root directory `""`).
    parent: Option<usize>,
    pub(super) key: String,
    pub(super) path: String,
}

impl PendingDir {
    pub(super) fn is_root(&self) -> bool {
        self.parent.is_none()
    }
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
        Self {
            slab: NodeSlab::default(),
            stack: vec![PendingDir {
                parent: None,
                key: String::new(),
                path: root,
            }],
            root_meta: None,
        }
    }

    pub(super) async fn record_listing<F, Fut>(
        &mut self,
        dir: PendingDir,
        listing: Listing,
        attached: T,
        on_dir: &mut F,
    ) -> Result<()>
    where
        F: FnMut(String, DirMetadata, T) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        if listing.subdirs.is_empty() {
            return self
                .emit_and_propagate(
                    DirNode {
                        parent: dir.parent,
                        key: dir.key,
                        meta: listing.files,
                        own_created_at: listing.created_at,
                        own_modified_at: listing.modified_at,
                        remaining_children: 0,
                        attached,
                    },
                    on_dir,
                )
                .await;
        }

        let node_id = self.slab.insert(DirNode {
            parent: dir.parent,
            key: dir.key,
            meta: listing.files,
            own_created_at: listing.created_at,
            own_modified_at: listing.modified_at,
            remaining_children: listing.subdirs.len(),
            attached,
        });
        let parent_key = self.slab.get(node_id).key.as_str();
        self.stack.reserve(listing.subdirs.len());
        for subdir in listing.subdirs.into_iter().rev() {
            let name = subdir.rsplit('/').next().unwrap_or_default();
            self.stack.push(PendingDir {
                parent: Some(node_id),
                key: join_key(parent_key, name),
                path: subdir,
            });
        }
        Ok(())
    }

    pub(super) async fn record_cached<F, Fut>(
        &mut self,
        dir: PendingDir,
        cached: DirMetadata,
        cache: Option<&dyn DirCache>,
        on_dir: &mut F,
    ) -> Result<()>
    where
        F: FnMut(String, DirMetadata, T) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        if let Some(cache) = cache {
            for (desc_key, desc_meta) in cache.descendants(&dir.key) {
                on_dir(desc_key, desc_meta, T::default()).await?;
            }
        }
        self.emit_and_propagate(
            DirNode {
                parent: dir.parent,
                key: dir.key,
                meta: cached,
                own_created_at: None,
                own_modified_at: None,
                remaining_children: 0,
                attached: T::default(),
            },
            on_dir,
        )
        .await
    }

    pub(super) async fn record_vanished<F, Fut>(
        &mut self,
        dir: PendingDir,
        on_dir: &mut F,
    ) -> Result<()>
    where
        F: FnMut(String, DirMetadata, T) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let Some(p) = dir.parent else {
            return Ok(());
        };
        let parent = self.slab.get_mut(p);
        parent.remaining_children -= 1;
        if parent.remaining_children == 0 {
            let node = self.slab.remove(p);
            self.emit_and_propagate(node, on_dir).await?;
        }
        Ok(())
    }

    async fn emit_and_propagate<F, Fut>(
        &mut self,
        mut node: DirNode<T>,
        on_dir: &mut F,
    ) -> Result<()>
    where
        F: FnMut(String, DirMetadata, T) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        loop {
            let mut meta = node.meta;
            match node.parent {
                Some(p) => {
                    let parent = self.slab.get_mut(p);
                    parent.meta += &meta;
                    parent.remaining_children -= 1;
                    let parent_ready = parent.remaining_children == 0;

                    meta.created_at = node.own_created_at.or(meta.created_at);
                    meta.modified_at = node.own_modified_at.or(meta.modified_at);
                    on_dir(node.key, meta, node.attached).await?;

                    if !parent_ready {
                        break;
                    }
                    node = self.slab.remove(p);
                }
                None => {
                    meta.created_at = node.own_created_at.or(meta.created_at);
                    meta.modified_at = node.own_modified_at.or(meta.modified_at);
                    on_dir(node.key, meta.clone(), node.attached).await?;
                    self.root_meta = Some(meta);
                    break;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::meta;

    #[tokio::test]
    async fn wide_leaf_dir_only_allocates_parent_slab_slot() {
        let mut state: WalkState<()> = WalkState::new("/root".to_owned());
        let mut emitted = Vec::new();
        let mut on_dir = |key: String, dir_meta: DirMetadata, ()| {
            emitted.push((key, dir_meta));
            std::future::ready(Ok(()))
        };

        let root = state.stack.pop().unwrap();
        let subdirs = (0..1000).map(|i| format!("/root/d{i}")).collect();
        state
            .record_listing(
                root,
                Listing {
                    subdirs,
                    files: meta(1, 1),
                    ..Default::default()
                },
                (),
                &mut on_dir,
            )
            .await
            .unwrap();

        // Only the root itself is in the slab; none of its 1000 queued children are.
        assert_eq!(state.slab.slots.len(), 1);
        assert_eq!(state.stack.len(), 1000);

        while let Some(dir) = state.stack.pop() {
            state
                .record_listing(
                    dir,
                    Listing {
                        files: meta(2, 1),
                        ..Default::default()
                    },
                    (),
                    &mut on_dir,
                )
                .await
                .unwrap();
        }

        assert_eq!(state.slab.slots.len(), 1);
        assert_eq!(state.slab.free.len(), 1);
        assert_eq!(state.root_meta, Some(meta(2001, 1001)));
        assert_eq!(emitted.len(), 1001);
        assert_eq!(emitted.last().unwrap().0, "");
    }

    #[tokio::test]
    async fn leaf_and_cached_root_allocate_zero_slab_slots() {
        let mut leaf_state: WalkState<()> = WalkState::new("/leaf".to_owned());
        let mut on_dir = |_: String, _: DirMetadata, ()| std::future::ready(Ok(()));
        let root = leaf_state.stack.pop().unwrap();
        leaf_state
            .record_listing(
                root,
                Listing {
                    files: meta(10, 2),
                    ..Default::default()
                },
                (),
                &mut on_dir,
            )
            .await
            .unwrap();
        assert_eq!(leaf_state.slab.slots.len(), 0);
        assert_eq!(leaf_state.root_meta, Some(meta(10, 2)));

        let mut cached_state: WalkState<()> = WalkState::new("/cached".to_owned());
        let root = cached_state.stack.pop().unwrap();
        cached_state
            .record_cached(root, meta(42, 3), None, &mut on_dir)
            .await
            .unwrap();
        assert_eq!(cached_state.slab.slots.len(), 0);
        assert_eq!(cached_state.root_meta, Some(meta(42, 3)));
    }
}
