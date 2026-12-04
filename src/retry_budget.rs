use std::sync::Arc;
use std::time::Duration;

use opendal::raw::oio::{Read, ReadStream};
use opendal::raw::{
    Layer, OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpRestore, OpStat,
    OpWrite, RpCreateDir, RpPresign, RpRead, RpRename, RpRestore, RpStat, Service, ServiceInfo,
    Servicer, oio,
};
use opendal::{
    Buffer, BytesRange, Capability, Error, ErrorKind, Metadata, OperationContext, Result,
};
use tokio::time::{Instant, sleep_until, timeout_at};

use crate::RetryConfig;

#[derive(Clone, Copy, Debug)]
pub(crate) struct RetryBudgetLayer {
    pub(crate) retry: RetryConfig,
    pub(crate) duration: Duration,
}

// Use a deadline around each attempt and keep mutable bodies in their wrappers.
// Cancelling an outer timeout around OpenDAL's RetryLayer loses the body while
// that layer owns it inside its retry future. In particular, abort would fail.
macro_rules! retry {
    ($budget:expr, $operation:expr) => {{
        let budget = $budget;
        let Some(deadline) = Instant::now().checked_add(budget.duration) else {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "invalid retry deadline",
            ));
        };
        let mut delay = budget.retry.delay;
        let mut remaining = budget.retry.max_retries;
        loop {
            let result = match timeout_at(deadline, $operation).await {
                Ok(result) => result,
                Err(_) => {
                    break Err(
                        Error::new(ErrorKind::Unexpected, "retry duration exhausted")
                            .set_persistent(),
                    );
                }
            };
            match result {
                Err(error) if error.is_temporary() && remaining > 0 => {
                    let Some(next_attempt) = Instant::now().checked_add(delay) else {
                        break Err(error.set_persistent());
                    };
                    if next_attempt >= deadline {
                        break Err(error.set_persistent());
                    }
                    remaining -= 1;
                    delay = delay.saturating_mul(2).min(budget.retry.max_delay);
                    sleep_until(next_attempt).await;
                    if Instant::now() >= deadline {
                        break Err(error.set_persistent());
                    }
                }
                Err(error) => break Err(error.set_persistent()),
                Ok(output) => break Ok(output),
            }
        }
    }};
}

impl Layer for RetryBudgetLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(BudgetService {
            inner,
            budget: *self,
        })
    }
}

#[derive(Debug)]
struct BudgetService {
    inner: Servicer,
    budget: RetryBudgetLayer,
}

impl Service for BudgetService {
    type Reader = BudgetBody<Arc<oio::Reader>>;
    type Writer = BudgetBody<oio::Writer>;
    type Lister = BudgetBody<oio::Lister>;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        retry!(self.budget, self.inner.stat(ctx, path, args.clone()))
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let inner = self.inner.read(ctx, path, args)?;
        Ok(self.budget.wrap(Arc::new(inner)))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let inner = self.inner.write(ctx, path, args)?;
        Ok(self.budget.wrap(inner))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let inner = self.inner.list(ctx, path, args)?;
        Ok(self.budget.wrap(inner))
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        retry!(self.budget, self.inner.create_dir(ctx, path, args.clone()))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCompose,
    ) -> Result<Self::Composer> {
        self.inner.compose(ctx, path, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}

impl RetryBudgetLayer {
    fn wrap<T>(self, inner: T) -> BudgetBody<T> {
        BudgetBody {
            inner,
            budget: self,
        }
    }
}

struct BudgetBody<T> {
    inner: T,
    budget: RetryBudgetLayer,
}

impl oio::Read for BudgetBody<Arc<oio::Reader>> {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (response, stream) = retry!(self.budget, self.inner.open(range))?;
        Ok((
            response,
            Box::new(BudgetReadStream {
                reader: self.inner.clone(),
                stream: Some(stream),
                range,
                consumed: 0,
                budget: self.budget,
            }),
        ))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        retry!(self.budget, self.inner.read(range))
    }
}

struct BudgetReadStream {
    reader: Arc<oio::Reader>,
    stream: Option<Box<dyn oio::ReadStreamDyn>>,
    range: BytesRange,
    consumed: u64,
    budget: RetryBudgetLayer,
}

impl BudgetReadStream {
    async fn read_chunk(&mut self) -> Result<Buffer> {
        // A failed stream is reopened at the first undelivered byte.
        let mut stream = match self.stream.take() {
            Some(stream) => stream,
            None => {
                self.range.advance(self.consumed);
                self.consumed = 0;
                self.reader.open(self.range).await?.1
            }
        };
        let chunk = stream.read().await?;
        self.consumed += chunk.len() as u64;
        self.stream = Some(stream);
        Ok(chunk)
    }
}

impl oio::ReadStream for BudgetReadStream {
    async fn read(&mut self) -> Result<Buffer> {
        retry!(self.budget, self.read_chunk())
    }
}

impl oio::Write for BudgetBody<oio::Writer> {
    async fn write(&mut self, buffer: Buffer) -> Result<()> {
        retry!(self.budget, self.inner.write(buffer.clone()))
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        retry!(self.budget, self.inner.copy_from(path, args.clone(), range))
    }

    async fn close(&mut self) -> Result<Metadata> {
        retry!(self.budget, self.inner.close())
    }

    async fn abort(&mut self) -> Result<()> {
        retry!(self.budget, self.inner.abort())
    }
}

impl oio::List for BudgetBody<oio::Lister> {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        retry!(self.budget, self.inner.next())
    }
}
