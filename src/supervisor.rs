use std::{collections::VecDeque, io, path::Path, process::Stdio, sync::Arc, time::Duration};

use axum::{body::Bytes, http::StatusCode};
use parking_lot::Mutex;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch},
    time::{Instant, sleep_until, timeout, timeout_at},
};

use crate::wire;

const WAITING: usize = 16;
const QUEUE_BUDGET: Duration = Duration::from_secs(3);
const START_BUDGET: Duration = Duration::from_secs(2);
const RUN_BUDGET: Duration = Duration::from_secs(2);
const IDLE: Duration = Duration::from_secs(30);
const GRACE: Duration = Duration::from_millis(250);
const STOP_BUDGET: Duration = Duration::from_secs(1);
const BACKOFF: Duration = Duration::from_secs(1);
const UNAVAILABLE: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
const DEADLINE: StatusCode = StatusCode::GATEWAY_TIMEOUT;
const BAD_WORKER: StatusCode = StatusCode::BAD_GATEWAY;

type Response = Result<(StatusCode, Bytes), StatusCode>;

#[derive(Clone)]
pub(crate) struct Queue {
    inbox: Arc<Inbox>,
    pub(crate) metrics: watch::Receiver<Metrics>,
}

struct Inbox {
    waiting: Mutex<VecDeque<Job>>,
    slots: Arc<Semaphore>,
    ready: Notify,
}

impl Inbox {
    async fn next(&self) -> Job {
        loop {
            if let Some(job) = self.waiting.lock().pop_front() {
                return job;
            }
            self.ready.notified().await;
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Metrics {
    pub(crate) alive: bool,
    pub(crate) stopping: bool,
    pub(crate) started: u64,
    pub(crate) reaped: u64,
}

pub(crate) struct Supervisor {
    inbox: Arc<Inbox>,
    metrics: watch::Sender<Metrics>,
    shutdown: watch::Receiver<bool>,
}

struct Job {
    method: u8,
    body: Bytes,
    by: Instant,
    opening: oneshot::Sender<()>,
    reply: oneshot::Sender<Response>,
    permit: OwnedSemaphorePermit,
}

impl Queue {
    pub(crate) fn new(shutdown: watch::Receiver<bool>) -> (Self, Supervisor) {
        let inbox = Arc::new(Inbox {
            waiting: Mutex::new(VecDeque::with_capacity(WAITING)),
            slots: Arc::new(Semaphore::new(WAITING)),
            ready: Notify::new(),
        });
        let (metrics, observer) = watch::channel(Metrics::default());
        (
            Self {
                inbox: inbox.clone(),
                metrics: observer,
            },
            Supervisor {
                inbox,
                metrics,
                shutdown,
            },
        )
    }

    pub(crate) fn waiting(&self) -> usize {
        WAITING - self.inbox.slots.available_permits()
    }

    pub(crate) async fn call(&self, method: u8, body: Bytes) -> Response {
        let (opening, dispatched) = oneshot::channel();
        let (reply, finished) = oneshot::channel();
        let now = Instant::now();
        let by = now + QUEUE_BUDGET;
        {
            let mut waiting = self.inbox.waiting.lock();
            while waiting.front().is_some_and(|job| job.by <= now) {
                if let Some(job) = waiting.pop_front() {
                    job.finish(Err(DEADLINE));
                }
            }
            waiting.retain(|job| !job.opening.is_closed() && !job.reply.is_closed());
            let permit = self
                .inbox
                .slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| UNAVAILABLE)?;
            waiting.push_back(Job {
                method,
                body,
                by,
                opening,
                reply,
                permit,
            });
        }
        self.inbox.ready.notify_one();
        timeout_at(by, dispatched)
            .await
            .map_err(|_| DEADLINE)?
            .map_err(|_| UNAVAILABLE)?;
        finished.await.map_err(|_| BAD_WORKER)?
    }
}

impl Job {
    fn finish(self, result: Response) {
        let _ = self.opening.send(());
        let _ = self.reply.send(result);
    }
}

struct Worker {
    child: Child,
    input: ChildStdin,
    output: ChildStdout,
}

impl Worker {
    fn spawn(executable: &Path, artifact: &Path) -> io::Result<Self> {
        let mut child = Command::new(executable)
            .arg("--wasm-worker")
            .arg(artifact)
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        // Piped stdio is configured above; an ownership failure must end the host.
        let input = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("missing child input"))?;
        let output = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("missing child output"))?;
        Ok(Self {
            child,
            input,
            output,
        })
    }

    async fn invoke(&mut self, method: u8, body: &[u8]) -> io::Result<(StatusCode, Bytes)> {
        self.input.write_u8(method).await?;
        wire::write_body(&mut self.input, body).await?;
        let status = self.output.read_u16().await?;
        if !(200..=599).contains(&status) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let status = StatusCode::from_u16(status).map_err(|_| io::ErrorKind::InvalidData)?;
        let body = wire::read_body(&mut self.output).await?;
        Ok((status, body))
    }

    async fn stop(self, graceful: bool) -> io::Result<()> {
        let Self {
            mut child,
            input,
            output,
        } = self;
        drop(input);
        drop(output);
        let by = Instant::now() + STOP_BUDGET;
        if graceful && let Ok(result) = timeout(GRACE, child.wait()).await {
            return result.map(|_| ());
        }
        child.start_kill()?;
        // Fail closed rather than starting another generation if the child cannot be reaped.
        timeout_at(by, child.wait()).await??;
        Ok(())
    }
}

impl Supervisor {
    pub(crate) async fn run(mut self, executable: &Path, artifact: &Path) -> io::Result<()> {
        let mut live: Option<Worker> = None;
        let mut idle_at = Instant::now();
        let mut closing = self.shutdown.clone();
        let inbox = self.inbox.clone();
        loop {
            let job = if let Some(worker) = &mut live {
                tokio::select! {
                    biased;
                    _ = closing.wait_for(|stopping| *stopping) => break,
                    exit = worker.child.wait() => {
                        exit?;
                        live = None;
                        self.reaped();
                        self.cooldown().await;
                        continue;
                    }
                    // A queued arrival takes precedence over an uncommitted stop.
                    job = inbox.next() => job,
                    () = sleep_until(idle_at) => {
                        if let Some(worker) = live.take() {
                            self.stop(worker, true).await?;
                        }
                        continue;
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    _ = closing.wait_for(|stopping| *stopping) => break,
                    job = inbox.next() => job,
                }
            };
            if job.opening.is_closed() || job.reply.is_closed() {
                continue;
            }
            if Instant::now() >= job.by {
                job.finish(Err(DEADLINE));
                continue;
            }
            if live.is_none() {
                let by = Instant::now() + START_BUDGET;
                let Some(mut worker) = self.spawn(executable, artifact)? else {
                    job.finish(Err(UNAVAILABLE));
                    self.cooldown().await;
                    continue;
                };
                if !matches!(
                    timeout_at(by, worker.output.read_u8()).await,
                    Ok(Ok(wire::READY))
                ) {
                    job.finish(Err(UNAVAILABLE));
                    self.reject_waiters();
                    self.stop(worker, false).await?;
                    self.cooldown().await;
                    continue;
                }
                live = Some(worker);
                idle_at = Instant::now() + IDLE;
            }
            if *self.shutdown.borrow() {
                job.finish(Err(UNAVAILABLE));
                break;
            }
            if Instant::now() >= job.by {
                job.finish(Err(DEADLINE));
                continue;
            }
            let Job {
                method,
                body,
                opening,
                reply,
                permit,
                ..
            } = job;
            drop(permit);
            if opening.send(()).is_err() || reply.is_closed() {
                continue;
            }
            let worker = live
                .take()
                .ok_or_else(|| io::Error::other("lost live worker"))?;
            live = self.dispatch(worker, method, &body, reply).await?;
            idle_at = Instant::now() + IDLE;
        }
        self.reject_waiters();
        if let Some(worker) = live {
            self.stop(worker, true).await?;
        }
        Ok(())
    }

    async fn dispatch(
        &mut self,
        mut worker: Worker,
        method: u8,
        body: &[u8],
        mut reply: oneshot::Sender<Response>,
    ) -> io::Result<Option<Worker>> {
        let result = tokio::select! {
            biased;
            () = reply.closed() => None,
            response = timeout(RUN_BUDGET, worker.invoke(method, body)) => Some(response),
        };
        let (status, broken_pipe) = match result {
            Some(Ok(Ok(response))) => {
                let _ = reply.send(Ok(response));
                return Ok(Some(worker));
            }
            Some(Ok(Err(_))) => (BAD_WORKER, true),
            Some(Err(_)) => (DEADLINE, false),
            None => (BAD_WORKER, false),
        };
        let _ = reply.send(Err(status));
        if broken_pipe {
            self.reject_waiters();
        }
        self.stop(worker, false).await?;
        if broken_pipe {
            self.cooldown().await;
        }
        Ok(None)
    }

    fn spawn(&self, executable: &Path, artifact: &Path) -> io::Result<Option<Worker>> {
        let child = match Worker::spawn(executable, artifact) {
            Ok(child) => child,
            Err(error) if error.kind() == io::ErrorKind::Other => return Err(error),
            Err(_) => return Ok(None),
        };
        self.metrics.send_modify(|m| {
            m.alive = true;
            m.started += 1;
        });
        Ok(Some(child))
    }

    async fn stop(&self, worker: Worker, graceful: bool) -> io::Result<()> {
        self.metrics.send_modify(|m| m.stopping = true);
        worker.stop(graceful).await?;
        self.reaped();
        Ok(())
    }

    fn reaped(&self) {
        self.metrics.send_modify(|m| {
            m.alive = false;
            m.stopping = false;
            m.reaped += 1;
        });
    }

    fn reject_waiters(&self) {
        for job in self.inbox.waiting.lock().drain(..) {
            job.finish(Err(UNAVAILABLE));
        }
    }

    async fn cooldown(&mut self) {
        let end = Instant::now() + BACKOFF;
        self.reject_waiters();
        loop {
            tokio::select! {
                biased;
                _ = self.shutdown.wait_for(|stopping| *stopping) => break,
                () = sleep_until(end) => break,
                job = self.inbox.next() => job.finish(Err(UNAVAILABLE)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn full_queue_rejects_and_waiters_expire_without_dispatch() {
        let (_closing, shutdown) = watch::channel(false);
        let (queue, supervisor) = Queue::new(shutdown);
        let tasks = (0..WAITING)
            .map(|_| {
                let queue = queue.clone();
                tokio::spawn(async move { queue.call(wire::GET, Bytes::new()).await })
            })
            .collect::<Vec<_>>();
        tokio::task::yield_now().await;
        assert_eq!(queue.call(wire::GET, Bytes::new()).await, Err(UNAVAILABLE));
        for task in tasks {
            assert_eq!(task.await.ok(), Some(Err(DEADLINE)));
        }
        let new = tokio::spawn({
            let queue = queue.clone();
            async move { queue.call(wire::GET, Bytes::new()).await }
        });
        tokio::task::yield_now().await;
        assert_eq!(queue.waiting(), 1);
        supervisor.reject_waiters();
        assert_eq!(new.await.ok(), Some(Err(UNAVAILABLE)));
    }
}
