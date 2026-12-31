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
    reserved: usize,
    stopping: bool,
}

struct ReservationSlot {
    shared: Arc<(Mutex<SharedQueue>, Condvar)>,
    active: bool,
}

impl Drop for ReservationSlot {
    fn drop(&mut self) {
        if self.active {
            let (lock, _) = &*self.shared;
            let mut guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.reserved = guard.reserved.saturating_sub(1);
        }
    }
}

/// Pre-reserved capacity slot on [`AsyncWorkerPool`] guaranteeing infallible job submission.
///
/// Dropping an unsubmitted [`WorkerPermit`] releases its reserved queue slot automatically.
pub struct WorkerPermit<T> {
    slot: ReservationSlot,
    result_tx: mpsc::Sender<T>,
    wakeup_tx: UnixStream,
}

impl<T: Send + 'static> WorkerPermit<T> {
    /// Commits `task` into the pre-reserved worker queue slot without possibility of capacity rejection.
    pub fn submit<F>(mut self, task: F)
    where
        F: FnOnce() -> T + Send + 'static,
    {
        self.slot.active = false;
        let tx = self.result_tx;
        let mut wakeup = self.wakeup_tx;

        let job: BoxedJob = Box::new(move || {
            let outcome = task();
            if tx.send(outcome).is_ok() {
                let _ = wakeup.write(&[1_u8]);
            }
        });

        let (lock, cvar) = &*self.slot.shared;
        let mut guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.reserved = guard.reserved.saturating_sub(1);
        if !guard.stopping {
            guard.jobs.push_back(job);
            cvar.notify_one();
        }
    }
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
                reserved: 0,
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

    /// Reserves one queue slot and clones the wakeup descriptor ahead of mutating caller state.
    ///
    /// Returns `Ok(Some(permit))` if capacity was reserved, or `Ok(None)` if the queue is saturated.
    pub fn try_reserve(&self) -> Result<Option<WorkerPermit<T>>, DaemonError> {
        let (lock, _) = &*self.shared;
        {
            let Ok(mut guard) = lock.lock() else {
                return Ok(None);
            };
            if guard.stopping
                || guard.jobs.len().saturating_add(guard.reserved) >= self.max_queued_tasks
            {
                return Ok(None);
            }
            guard.reserved += 1;
        }

        let slot = ReservationSlot {
            shared: Arc::clone(&self.shared),
            active: true,
        };
        let wakeup_tx = self
            .wakeup_tx
            .try_clone()
            .map_err(|source| DaemonError::Io {
                context: "cloning async worker wakeup socket",
                source,
            })?;
        set_cloexec(&wakeup_tx)?;

        Ok(Some(WorkerPermit {
            slot,
            result_tx: self.result_tx.clone(),
            wakeup_tx,
        }))
    }

    /// Submits an off-thread closure producing `T`.
    ///
    /// Returns `Ok(true)` if queued, or `Ok(false)` if the bounded queue is currently saturated.
    pub fn try_submit<F>(&self, task: F) -> Result<bool, DaemonError>
    where
        F: FnOnce() -> T + Send + 'static,
    {
        let Some(permit) = self.try_reserve()? else {
            return Ok(false);
        };
        permit.submit(task);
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

#[cfg(test)]
mod tests {
    use {
        super::*,
        core::time::Duration,
        std::{sync::Barrier, time::Instant},
    };

    #[test]
    fn permit_reservation_enforces_queue_cap_and_releases_on_drop()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut pool = AsyncWorkerPool::<u32>::new(1, 1)?;
        let gate = Arc::new(Barrier::new(2));
        let gate_worker = Arc::clone(&gate);

        // Occupy the single running worker thread.
        assert!(pool.try_submit(move || {
            gate_worker.wait();
            10_u32
        })?);

        // Wait briefly until the worker pops job #1 from the queue.
        let wait_start = Instant::now();
        loop {
            let (lock, _) = &*pool.shared;
            if lock.lock().is_ok_and(|g| g.jobs.is_empty()) {
                break;
            }
            assert!(wait_start.elapsed() < Duration::from_secs(2));
            std::thread::sleep(Duration::from_millis(5));
        }

        // Reserve the 1 queued slot, verify a second reservation is rejected, then drop it unused.
        let permit_unused = pool.try_reserve()?.expect("first permit");
        assert!(pool.try_reserve()?.is_none());
        drop(permit_unused);

        // Dropping `permit_unused` must release the slot immediately so a new reservation succeeds.
        let permit_used = pool
            .try_reserve()?
            .expect("second permit after drop release");
        assert!(pool.try_reserve()?.is_none());
        permit_used.submit(|| 20_u32);
        assert!(!pool.try_submit(|| 30_u32)?);

        // Release job #1 and verify both job #1 and job #2 complete cleanly.
        gate.wait();
        pool.shutdown_and_join();
        let results = pool.drain_completed();
        assert_eq!(results, vec![10, 20]);
        Ok(())
    }
}
