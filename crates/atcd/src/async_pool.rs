use {
    crate::{client_conn::set_cloexec, error::DaemonError},
    std::{
        collections::VecDeque,
        io::{ErrorKind, Read, Write},
        os::{
            fd::{AsFd, BorrowedFd},
            unix::net::UnixStream,
        },
        sync::{Arc, Condvar, Mutex, mpsc},
        thread::JoinHandle,
    },
};

/// Default background worker thread count handling blocking subprocess probes and holder waits
/// outside the single-threaded `atcd serve` `poll(2)` event loop.
pub const DEFAULT_WORKER_THREADS: usize = 4;

/// Maximum pending background tasks allowed in the worker queue before rejecting overload fast.
pub const MAX_QUEUED_WORKER_TASKS: usize = 256;

type BoxedJob = Box<dyn FnOnce() + Send + 'static>;

struct SharedQueue {
    jobs: VecDeque<BoxedJob>,
    stopping: bool,
}

/// Bounded thread pool paired with an `mpsc` result channel and a non-blocking `UnixStream`
/// wakeup pipe so off-thread completions wake `DaemonServer::poll_once` with zero polling delay.
pub struct AsyncWorkerPool<T> {
    shared: Arc<(Mutex<SharedQueue>, Condvar)>,
    max_queued_tasks: usize,
    result_tx: mpsc::Sender<T>,
    result_rx: mpsc::Receiver<T>,
    wakeup_tx: UnixStream,
    wakeup_rx: UnixStream,
    workers: Vec<JoinHandle<()>>,
}

impl<T: Send + 'static> AsyncWorkerPool<T> {
    pub fn new(thread_count: usize, max_queued_tasks: usize) -> Result<Self, DaemonError> {
        let (wakeup_tx, wakeup_rx) = UnixStream::pair().map_err(|source| DaemonError::Io {
            context: "creating async worker wakeup socketpair",
            source,
        })?;
        set_cloexec(&wakeup_tx)?;
        set_cloexec(&wakeup_rx)?;
        wakeup_tx
            .set_nonblocking(true)
            .and_then(|()| wakeup_rx.set_nonblocking(true))
            .map_err(|source| DaemonError::Io {
                context: "setting O_NONBLOCK on async worker wakeup socketpair",
                source,
            })?;

        let (result_tx, result_rx) = mpsc::channel();
        let shared = Arc::new((
            Mutex::new(SharedQueue {
                jobs: VecDeque::new(),
                stopping: false,
            }),
            Condvar::new(),
        ));

        let count = thread_count.max(1);
        let mut workers = Vec::with_capacity(count);
        for _ in 0..count {
            let shared_ref = Arc::clone(&shared);
            workers.push(std::thread::spawn(move || worker_loop(shared_ref)));
        }

        Ok(Self {
            shared,
            max_queued_tasks: max_queued_tasks.max(1),
            result_tx,
            result_rx,
            wakeup_tx,
            wakeup_rx,
            workers,
        })
    }

    pub fn wakeup_fd(&self) -> BorrowedFd<'_> {
        self.wakeup_rx.as_fd()
    }

    /// Submits an off-thread closure producing `T`.
    ///
    /// Returns `Ok(true)` if queued, or `Ok(false)` if the bounded queue is currently saturated.
    pub fn try_submit<F>(&self, task: F) -> Result<bool, DaemonError>
    where
        F: FnOnce() -> T + Send + 'static,
    {
        let tx = self.result_tx.clone();
        let mut wakeup = self
            .wakeup_tx
            .try_clone()
            .map_err(|source| DaemonError::Io {
                context: "cloning async worker wakeup socket",
                source,
            })?;
        set_cloexec(&wakeup)?;

        let job: BoxedJob = Box::new(move || {
            let outcome = task();
            if tx.send(outcome).is_ok() {
                let _ = wakeup.write(&[1_u8]);
            }
        });

        let (lock, cvar) = &*self.shared;
        let Ok(mut guard) = lock.lock() else {
            return Ok(false);
        };
        if guard.stopping || guard.jobs.len() >= self.max_queued_tasks {
            return Ok(false);
        }
        guard.jobs.push_back(job);
        cvar.notify_one();
        Ok(true)
    }

    /// Drains the wakeup pipe and returns all completed worker outputs currently ready.
    pub fn drain_completed(&mut self) -> Vec<T> {
        let mut scratch = [0_u8; 64];
        loop {
            match self.wakeup_rx.read(&mut scratch) {
                Ok(0) => break,
                Ok(_) => continue,
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }

        let mut completed = Vec::new();
        while let Ok(item) = self.result_rx.try_recv() {
            completed.push(item);
        }
        completed
    }

    /// Signals all workers to finish queued tasks and exit, joining every worker thread.
    pub fn shutdown_and_join(&mut self) {
        let (lock, cvar) = &*self.shared;
        if let Ok(mut guard) = lock.lock() {
            guard.stopping = true;
            cvar.notify_all();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

impl<T> Drop for AsyncWorkerPool<T> {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.shared;
        if let Ok(mut guard) = lock.lock() {
            guard.stopping = true;
            cvar.notify_all();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

fn worker_loop(shared: Arc<(Mutex<SharedQueue>, Condvar)>) {
    let (lock, cvar) = &*shared;
    loop {
        let next_job = {
            let Ok(mut guard) = lock.lock() else {
                return;
            };
            while guard.jobs.is_empty() && !guard.stopping {
                guard = match cvar.wait(guard) {
                    Ok(g) => g,
                    Err(_) => return,
                };
            }
            if let Some(job) = guard.jobs.pop_front() {
                job
            } else {
                return;
            }
        };
        next_job();
    }
}
