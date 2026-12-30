use std::collections::HashMap;
use std::sync::Arc;

use opendal::raw::{
    Layer, OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpRestore, OpStat,
    OpWrite, RpCreateDir, RpPresign, RpRename, RpRestore, RpStat, Service, ServiceInfo, Servicer,
    Timestamp, oio,
};
use opendal::{Capability, OperationContext};

/// Test layer that attaches deterministic `last_modified` timestamps to
/// entries returned by `Memory` (which doesn't store timestamps).
#[derive(Debug, Clone)]
pub(crate) struct TimestampLayer {
    times: Arc<HashMap<String, Timestamp>>,
    gates: Arc<HashMap<(String, bool), Arc<tokio::sync::Barrier>>>,
}

impl TimestampLayer {
    pub(crate) fn new(times: HashMap<String, Timestamp>) -> Self {
        Self {
            times: Arc::new(times),
            gates: Arc::default(),
        }
    }

    /// Synchronize the first reads of two listings to test concurrent progress.
    pub(crate) fn rendezvous(a: (&str, bool), b: (&str, bool)) -> Self {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        Self {
            times: Arc::default(),
            gates: Arc::new(HashMap::from([
                ((a.0.to_owned(), a.1), barrier.clone()),
                ((b.0.to_owned(), b.1), barrier),
            ])),
        }
    }
}

impl Layer for TimestampLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(TimestampService {
            inner,
            times: Arc::clone(&self.times),
            gates: self.gates.clone(),
        })
    }
}

#[derive(Debug)]
struct TimestampService {
    gates: Arc<HashMap<(String, bool), Arc<tokio::sync::Barrier>>>,
    inner: Servicer,
    times: Arc<HashMap<String, Timestamp>>,
}

struct TimestampLister {
    gate: Option<Arc<tokio::sync::Barrier>>,
    inner: oio::Lister,
    times: Arc<HashMap<String, Timestamp>>,
}

impl oio::List for TimestampLister {
    async fn next(&mut self) -> opendal::Result<Option<oio::Entry>> {
        if let Some(gate) = self.gate.take() {
            gate.wait().await;
        }
        let Some(entry) = self.inner.next().await? else {
            return Ok(None);
        };
        if let Some(&ts) = self.times.get(entry.path()) {
            let path = entry.path().to_owned();
            let mut builder = entry.metadata().clone().into_builder();
            builder.last_modified(ts);
            return Ok(Some(oio::Entry::with(path, builder.build())));
        }
        Ok(Some(entry))
    }
}

impl Service for TimestampService {
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = TimestampLister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> opendal::Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpStat,
    ) -> opendal::Result<RpStat> {
        let rp = self.inner.stat(ctx, path, args).await?;
        if let Some(&ts) = self.times.get(path) {
            return Ok(rp.map_metadata(|m| {
                let mut builder = m.into_builder();
                builder.last_modified(ts);
                builder.build()
            }));
        }
        Ok(rp)
    }

    fn read(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRead,
    ) -> opendal::Result<Self::Reader> {
        self.inner.read(ctx, path, args)
    }

    fn write(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpWrite,
    ) -> opendal::Result<Self::Writer> {
        self.inner.write(ctx, path, args)
    }

    fn delete(&self, ctx: &OperationContext) -> opendal::Result<Self::Deleter> {
        self.inner.delete(ctx)
    }

    fn list(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpList,
    ) -> opendal::Result<Self::Lister> {
        Ok(TimestampLister {
            gate: self
                .gates
                .get(&(path.to_owned(), args.recursive()))
                .cloned(),
            inner: self.inner.list(ctx, path, args)?,
            times: Arc::clone(&self.times),
        })
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> opendal::Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(
        &self,
        ctx: &OperationContext,
        to: &str,
        args: OpCompose,
    ) -> opendal::Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> opendal::Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> opendal::Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> opendal::Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}
