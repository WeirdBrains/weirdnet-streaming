//! One stream, many listeners, in process. The network side ([`crate::net`]) is a listener too.
use crate::types::{BufferPolicy, Frame, Overflow, StreamError, StreamEvent, StreamInfo};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::Notify;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

enum Item {
    Frame(Frame),
    Info(StreamInfo),
}

struct QState {
    items: VecDeque<Item>,
    policy: BufferPolicy,
    waiting_key: bool,
    dropped: u64,
    delivered: u64,
    overrun: bool,
    ended: bool,
    closed: bool,
}

struct Queue {
    id: u64,
    label: String,
    state: Mutex<QState>,
    notify: Notify,
}

impl Queue {
    fn frames_queued(s: &QState) -> usize {
        s.items.iter().filter(|i| matches!(i, Item::Frame(_))).count()
    }

    fn push(&self, frame: &Frame) {
        let mut s = lock(&self.state);
        if s.closed || s.overrun || s.ended {
            return;
        }
        if s.waiting_key {
            if !frame.key {
                return;
            }
            s.waiting_key = false;
        }
        if Queue::frames_queued(&s) >= s.policy.max_frames.max(1) {
            match s.policy.overflow {
                Overflow::DropOldest => {
                    if let Some(pos) = s.items.iter().position(|i| matches!(i, Item::Frame(_))) {
                        s.items.remove(pos);
                        s.dropped += 1;
                    }
                }
                Overflow::SkipToKey => {
                    let n = Queue::frames_queued(&s) as u64;
                    s.items.retain(|i| !matches!(i, Item::Frame(_)));
                    s.dropped += n;
                    if !frame.key {
                        s.waiting_key = true;
                        s.dropped += 1;
                        drop(s);
                        self.notify.notify_one();
                        return;
                    }
                }
                Overflow::Disconnect => {
                    s.items.clear();
                    s.overrun = true;
                    drop(s);
                    self.notify.notify_one();
                    return;
                }
            }
        }
        s.items.push_back(Item::Frame(frame.clone()));
        drop(s);
        self.notify.notify_one();
    }

    fn push_info(&self, info: &StreamInfo) {
        let mut s = lock(&self.state);
        if !s.closed {
            s.items.push_back(Item::Info(info.clone()));
        }
        drop(s);
        self.notify.notify_one();
    }

    fn end(&self) {
        lock(&self.state).ended = true;
        self.notify.notify_one();
    }
}

struct Inner {
    info: StreamInfo,
    queues: Vec<Arc<Queue>>,
    next_id: u64,
    ended: bool,
}

/// The sending side of one stream. Cheap to clone; clones share the stream.
#[derive(Clone)]
pub struct Publisher {
    inner: Arc<Mutex<Inner>>,
}

/// One listener as the publisher sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListenerInfo {
    /// A number unique within this publisher.
    pub id: u64,
    /// A label from the listener (for a network listener, its peer id).
    pub label: String,
    /// Frames waiting in its queue.
    pub queued: usize,
    /// Frames it has taken.
    pub delivered: u64,
    /// Frames its overflow policy dropped.
    pub dropped: u64,
    /// Disconnected for falling behind.
    pub overrun: bool,
}

impl Publisher {
    /// A new stream.
    pub fn new(info: StreamInfo) -> Self {
        Publisher { inner: Arc::new(Mutex::new(Inner { info, queues: Vec::new(), next_id: 1, ended: false })) }
    }

    /// The stream's info.
    pub fn info(&self) -> StreamInfo {
        lock(&self.inner).info.clone()
    }

    /// Change the info; listeners get [`StreamEvent::InfoChanged`].
    pub fn set_info(&self, info: StreamInfo) {
        let mut g = lock(&self.inner);
        g.info = info.clone();
        for q in &g.queues {
            q.push_info(&info);
        }
    }

    /// Send a frame to every listener. Never blocks; a full queue follows its overflow policy.
    pub fn send(&self, frame: Frame) -> Result<(), StreamError> {
        let mut g = lock(&self.inner);
        if g.ended {
            return Err(StreamError::Ended);
        }
        g.queues.retain(|q| !lock(&q.state).closed);
        for q in &g.queues {
            q.push(&frame);
        }
        Ok(())
    }

    /// A new listener at the live edge: it starts at the next key frame.
    pub fn listen(&self, policy: BufferPolicy) -> Listener {
        self.listen_as("", policy)
    }

    /// [`Publisher::listen`] with a label shown in [`Publisher::listeners`].
    pub fn listen_as(&self, label: &str, policy: BufferPolicy) -> Listener {
        let mut g = lock(&self.inner);
        let id = g.next_id;
        g.next_id += 1;
        let q = Arc::new(Queue {
            id,
            label: label.to_string(),
            state: Mutex::new(QState {
                items: VecDeque::new(),
                policy,
                waiting_key: true,
                dropped: 0,
                delivered: 0,
                overrun: false,
                ended: g.ended,
                closed: false,
            }),
            notify: Notify::new(),
        });
        g.queues.push(q.clone());
        Listener { q, last_seq: None, held: None, ended_sent: false }
    }

    /// The listeners now.
    pub fn listeners(&self) -> Vec<ListenerInfo> {
        let g = lock(&self.inner);
        g.queues
            .iter()
            .filter_map(|q| {
                let s = lock(&q.state);
                (!s.closed).then(|| ListenerInfo {
                    id: q.id,
                    label: q.label.clone(),
                    queued: Queue::frames_queued(&s),
                    delivered: s.delivered,
                    dropped: s.dropped,
                    overrun: s.overrun,
                })
            })
            .collect()
    }

    /// End the stream; listeners get [`StreamEvent::Ended`] after what is queued.
    pub fn finish(&self) {
        let mut g = lock(&self.inner);
        g.ended = true;
        for q in &g.queues {
            q.end();
        }
    }

    /// Whether [`Publisher::finish`] was called.
    pub fn is_finished(&self) -> bool {
        lock(&self.inner).ended
    }
}

/// The receiving side of one in-process subscription. Dropping it leaves the stream.
pub struct Listener {
    q: Arc<Queue>,
    last_seq: Option<u64>,
    held: Option<Frame>,
    ended_sent: bool,
}

impl Listener {
    /// The next event without waiting: `Ok(None)` when nothing is queued yet.
    pub fn try_next(&mut self) -> Result<Option<StreamEvent>, StreamError> {
        if let Some(f) = self.held.take() {
            return Ok(Some(self.deliver(f)));
        }
        let mut s = lock(&self.q.state);
        if s.overrun {
            return Err(StreamError::Overrun);
        }
        match s.items.pop_front() {
            Some(Item::Info(i)) => Ok(Some(StreamEvent::InfoChanged(i))),
            Some(Item::Frame(f)) => {
                s.delivered += 1;
                drop(s);
                if let Some(last) = self.last_seq
                    && f.seq > last + 1
                {
                    let missed = f.seq - last - 1;
                    self.last_seq = Some(f.seq - 1);
                    self.held = Some(f);
                    return Ok(Some(StreamEvent::Gap { missed }));
                }
                Ok(Some(self.deliver(f)))
            }
            None if s.ended => {
                if self.ended_sent {
                    Err(StreamError::Ended)
                } else {
                    self.ended_sent = true;
                    Ok(Some(StreamEvent::Ended))
                }
            }
            None => Ok(None),
        }
    }

    fn deliver(&mut self, f: Frame) -> StreamEvent {
        self.last_seq = Some(self.last_seq.map_or(f.seq, |l| l.max(f.seq)));
        StreamEvent::Frame(f)
    }

    /// The next event, waiting for one. `None` once the stream has ended (after
    /// [`StreamEvent::Ended`]) or the listener was disconnected ([`Listener::overrun`]).
    pub async fn next(&mut self) -> Option<StreamEvent> {
        loop {
            match self.try_next() {
                Ok(Some(e)) => return Some(e),
                Ok(None) => self.q.notify.notified().await,
                Err(_) => return None,
            }
        }
    }

    /// Whether the overflow policy disconnected this listener.
    pub fn overrun(&self) -> bool {
        lock(&self.q.state).overrun
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        let mut s = lock(&self.q.state);
        s.closed = true;
        s.items.clear();
    }
}
