//! Own the socket task and optional REST poller for one connection.
//! Stop both before joining either. A forced shutdown is visible to the caller.

use std::time::Duration;

use anyhow::Context;
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{task::JoinHandle, time::timeout};
use tokio_util::sync::CancellationToken;

/// Poll peers on one task so validation and emission remain serialized.
/// Socket retries belong inside each peer. Returning ends the subscription group.
pub async fn supervise(
    cancel: &CancellationToken,
    lanes: impl IntoIterator<Item = impl Future<Output = ()>>,
) {
    let mut group: FuturesUnordered<_> = lanes.into_iter().collect();
    tokio::select! {
        biased;
        () = cancel.cancelled() => {}
        _ = group.next() => {}
    }
}

#[derive(Debug)]
pub struct Tasks {
    pub cancel: CancellationToken,
    socket: JoinHandle<()>,
    poller: Option<JoinHandle<()>>,
}

impl Tasks {
    pub fn new(
        cancel: CancellationToken,
        socket: JoinHandle<()>,
        poller: Option<JoinHandle<()>>,
    ) -> Self {
        Self {
            cancel,
            socket,
            poller,
        }
    }

    pub fn running(&self) -> bool {
        !self.cancel.is_cancelled()
            && !self.socket.is_finished()
            && self.poller.as_ref().is_none_or(|task| !task.is_finished())
    }

    pub async fn shutdown(self) -> anyhow::Result<()> {
        self.finish(Duration::from_secs(2)).await
    }

    async fn finish(mut self, deadline: Duration) -> anyhow::Result<()> {
        self.cancel.cancel();
        let (socket, poller) = tokio::join!(join(&mut self.socket, deadline), async {
            if let Some(task) = &mut self.poller {
                join(task, deadline).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
        socket.context("stopping market data socket")?;
        poller.context("stopping market data poller")
    }
}

async fn join(task: &mut JoinHandle<()>, deadline: Duration) -> anyhow::Result<()> {
    if let Ok(result) = timeout(deadline, &mut *task).await {
        Ok(result?)
    } else {
        task.abort();
        let _ = timeout(deadline, task).await;
        anyhow::bail!("task failed to stop in {deadline:?}, forced abort")
    }
}

impl Drop for Tasks {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.socket.abort();
        if let Some(task) = &self.poller {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn waits_for_both_on_cancellation() -> anyhow::Result<()> {
        let cancel = CancellationToken::new();
        let task = || {
            let token = cancel.clone();
            let (done, rx) = oneshot::channel();
            (
                tokio::spawn(async move {
                    token.cancelled().await;
                    tokio::task::yield_now().await;
                    let _ = done.send(());
                }),
                rx,
            )
        };
        let (socket, mut first) = task();
        let (poller, mut second) = task();
        let tasks = Tasks::new(cancel, socket, Some(poller));
        assert!(tasks.running());
        tasks.shutdown().await?;
        first.try_recv()?;
        second.try_recv()?;
        Ok(())
    }

    #[tokio::test]
    async fn a_stalled_poller_is_aborted_and_reported() {
        let cancel = CancellationToken::new();
        let socket = tokio::spawn(cancel.clone().cancelled_owned());
        let poller = tokio::spawn(std::future::pending());
        let abort = poller.abort_handle();
        let tasks = Tasks::new(cancel, socket, Some(poller));
        let result = tasks.finish(Duration::from_millis(10)).await;
        assert!(result.is_err_and(|e| format!("{e:#}").contains("forced abort")));
        assert!(abort.is_finished());
    }
}
