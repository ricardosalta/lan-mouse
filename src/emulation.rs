use crate::key_lease::{
    INPUT_LEASE_ACCEPT_ACK, INPUT_LEASE_OFFER_ACK, KEY_LEASE_ACCEPT_ACK, KEY_LEASE_SCAN_INTERVAL,
    KeyEventDecision, KeyLeaseReceiver,
};
use crate::listen::{LanMouseListener, ListenEvent, ListenerCreationError};
use futures::StreamExt;
use input_emulation::{EmulationHandle, InputEmulation, InputEmulationError};
use input_event::{Event, KeyboardEvent, PointerEvent};
use lan_mouse_proto::{Position, ProtoEvent};
use local_channel::mpsc::{Receiver, Sender, channel};
use std::{
    cell::Cell,
    collections::{HashMap, HashSet},
    net::SocketAddr,
    rc::Rc,
    time::{Duration, Instant},
};
use tokio::{
    select,
    task::{JoinHandle, spawn_local},
    time::MissedTickBehavior,
};

const STUCK_KEY_RELEASE_TIMEOUT: Duration = Duration::from_secs(1);
const PEER_DISCONNECT_TIMEOUT: Duration = Duration::from_secs(4);
// Poll frequently enough that stuck-key release stays within 1.25 s while
// network liveness gets a separate, less aggressive timeout.
const PEER_WATCHDOG_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PeerSilenceAction {
    None,
    ReleaseKeys,
    Disconnect,
}

fn peer_silence_action(elapsed: Duration, keys_released: bool) -> PeerSilenceAction {
    if elapsed > PEER_DISCONNECT_TIMEOUT {
        PeerSilenceAction::Disconnect
    } else if elapsed > STUCK_KEY_RELEASE_TIMEOUT && !keys_released {
        PeerSilenceAction::ReleaseKeys
    } else {
        PeerSilenceAction::None
    }
}

/// emulation handling events received from a listener
pub(crate) struct Emulation {
    task: JoinHandle<()>,
    request_tx: Sender<EmulationRequest>,
    event_rx: Receiver<EmulationEvent>,
}

pub(crate) enum EmulationEvent {
    Connected {
        addr: SocketAddr,
        fingerprint: String,
    },
    ConnectionAttempt {
        fingerprint: String,
    },
    /// new connection
    Entered {
        /// address of the connection
        addr: SocketAddr,
        /// position of the connection
        pos: lan_mouse_ipc::Position,
        /// certificate fingerprint of the connection
        fingerprint: String,
    },
    /// connection closed
    Disconnected {
        addr: SocketAddr,
    },
    /// the port of the listener has changed
    PortChanged(Result<u16, ListenerCreationError>),
    /// emulation was disabled
    EmulationDisabled,
    /// emulation was enabled
    EmulationEnabled,
    /// capture should be released
    ReleaseNotify,
}

enum EmulationRequest {
    Reenable,
    Release(SocketAddr),
    ChangePort(u16),
    Terminate,
}

impl Emulation {
    pub(crate) fn new(
        backend: Option<input_emulation::Backend>,
        listener: LanMouseListener,
    ) -> Self {
        let emulation_proxy = EmulationProxy::new(backend);
        let (request_tx, request_rx) = channel();
        let (event_tx, event_rx) = channel();
        let emulation_task = ListenTask {
            listener,
            emulation_proxy,
            request_rx,
            event_tx,
        };
        let task = spawn_local(emulation_task.run());
        Self {
            task,
            request_tx,
            event_rx,
        }
    }

    pub(crate) fn send_leave_event(&self, addr: SocketAddr) {
        self.request_tx
            .send(EmulationRequest::Release(addr))
            .expect("channel closed");
    }

    pub(crate) fn reenable(&self) {
        self.request_tx
            .send(EmulationRequest::Reenable)
            .expect("channel closed");
    }

    pub(crate) fn request_port_change(&self, port: u16) {
        self.request_tx
            .send(EmulationRequest::ChangePort(port))
            .expect("channel closed")
    }

    pub(crate) async fn event(&mut self) -> EmulationEvent {
        self.event_rx.recv().await.expect("channel closed")
    }

    /// wait for termination
    pub(crate) async fn terminate(&mut self) {
        log::debug!("terminating emulation");
        self.request_tx
            .send(EmulationRequest::Terminate)
            .expect("channel closed");
        if let Err(e) = (&mut self.task).await {
            log::warn!("{e}");
        }
    }
}

struct ListenTask {
    listener: LanMouseListener,
    emulation_proxy: EmulationProxy,
    request_rx: Receiver<EmulationRequest>,
    event_tx: Sender<EmulationEvent>,
}

impl ListenTask {
    async fn run(mut self) {
        let mut interval = tokio::time::interval(PEER_WATCHDOG_INTERVAL);
        let mut last_response = HashMap::new();
        let mut keys_released_for_stale = HashSet::new();
        let mut rejected_connections = HashMap::new();
        loop {
            select! {
                e = self.listener.next() => {match e {
                    Some(ListenEvent::Msg { event, addr }) => {
                        log::trace!("{event} <-<-<-<-<- {addr}");
                        last_response.insert(addr, Instant::now());
                        keys_released_for_stale.remove(&addr);
                        match event {
                            ProtoEvent::Enter(pos) => {
                                if let Some(fingerprint) = self.listener.get_certificate_fingerprint(addr).await {
                                    log::info!("releasing capture: {addr} entered this device");
                                    self.event_tx.send(EmulationEvent::ReleaseNotify).expect("channel closed");
                                    self.listener.reply(addr, ProtoEvent::Ack(INPUT_LEASE_OFFER_ACK)).await;
                                    self.event_tx.send(EmulationEvent::Entered{addr, pos: to_ipc_pos(pos), fingerprint}).expect("channel closed");
                                }
                            }
                            ProtoEvent::Ack(serial) if serial == KEY_LEASE_ACCEPT_ACK => {
                                log::debug!("{addr}: key-lease heartbeats negotiated");
                                self.emulation_proxy.enable_key_lease(addr, false);
                            }
                            ProtoEvent::Ack(serial) if serial == INPUT_LEASE_ACCEPT_ACK => {
                                log::debug!("{addr}: key- and button-lease heartbeats negotiated");
                                self.emulation_proxy.enable_key_lease(addr, true);
                            }
                            ProtoEvent::Leave(_) => {
                                last_response.remove(&addr);
                                keys_released_for_stale.remove(&addr);
                                self.emulation_proxy.remove(addr);
                                self.listener.reply(addr, ProtoEvent::Ack(0)).await;
                            }
                            ProtoEvent::Input(event) => self.emulation_proxy.consume(event, addr),
                            ProtoEvent::Ping => self.listener.reply(addr, ProtoEvent::Pong(self.emulation_proxy.emulation_active.get())).await,
                            _ => {}
                        }
                    }
                    Some(ListenEvent::Accept { addr, fingerprint }) => {
                        self.event_tx.send(EmulationEvent::Connected { addr, fingerprint }).expect("channel closed");
                    }
                    Some(ListenEvent::Rejected { fingerprint }) => {
                        if rejected_connections.insert(fingerprint.clone(), Instant::now())
                            .is_none_or(|i| i.elapsed() >= Duration::from_secs(2)) {
                                self.event_tx.send(EmulationEvent::ConnectionAttempt { fingerprint }).expect("channel closed");
                            }
                    }
                    None => break
                }}
                event = self.emulation_proxy.event() => {
                    self.event_tx.send(event).expect("channel closed");
                }
                request = self.request_rx.recv() => match request.expect("channel closed") {
                    // reenable emulation
                    EmulationRequest::Reenable => self.emulation_proxy.reenable(),
                    // notify the other end that we hit a barrier (should release capture)
                    EmulationRequest::Release(addr) => self.listener.reply(addr, ProtoEvent::Leave(0)).await,
                    EmulationRequest::ChangePort(port) => {
                        self.listener.request_port_change(port);
                        let result = self.listener.port_changed().await;
                        self.event_tx.send(EmulationEvent::PortChanged(result)).expect("channel closed");
                    }
                    EmulationRequest::Terminate => break,
                },
                _ = interval.tick() => {
                    let mut disconnected = Vec::new();
                    for (&addr, instant) in &last_response {
                        match peer_silence_action(
                            instant.elapsed(),
                            keys_released_for_stale.contains(&addr),
                        ) {
                            PeerSilenceAction::None => {}
                            PeerSilenceAction::ReleaseKeys => {
                                log::warn!("releasing stuck keys: {addr} not responding");
                                self.emulation_proxy.release_keys(addr);
                                keys_released_for_stale.insert(addr);
                            }
                            PeerSilenceAction::Disconnect => {
                                log::warn!("disconnecting stale peer: {addr} not responding");
                                self.emulation_proxy.remove(addr);
                                self.event_tx.send(EmulationEvent::Disconnected { addr }).expect("channel closed");
                                disconnected.push(addr);
                            }
                        }
                    }
                    for addr in disconnected {
                        last_response.remove(&addr);
                        keys_released_for_stale.remove(&addr);
                    }
                }
            }
        }
        self.listener.terminate().await;
        self.emulation_proxy.terminate().await;
    }
}

/// proxy handling the actual input emulation,
/// discarding events when it is disabled
pub(crate) struct EmulationProxy {
    emulation_active: Rc<Cell<bool>>,
    exit_requested: Rc<Cell<bool>>,
    request_tx: Sender<ProxyRequest>,
    event_rx: Receiver<EmulationEvent>,
    task: JoinHandle<()>,
}

enum ProxyRequest {
    Input(Event, SocketAddr),
    ReleaseKeys(SocketAddr),
    EnableKeyLease(SocketAddr, bool),
    Remove(SocketAddr),
    Terminate,
    Reenable,
}

impl EmulationProxy {
    fn new(backend: Option<input_emulation::Backend>) -> Self {
        let (request_tx, request_rx) = channel();
        let (event_tx, event_rx) = channel();
        let emulation_active = Rc::new(Cell::new(false));
        let exit_requested = Rc::new(Cell::new(false));
        let emulation_task = EmulationTask {
            backend,
            exit_requested: exit_requested.clone(),
            request_rx,
            event_tx,
            handles: Default::default(),
            key_leases: Default::default(),
            button_leases: Default::default(),
            next_id: 0,
        };
        let task = spawn_local(emulation_task.run());
        Self {
            emulation_active,
            exit_requested,
            request_tx,
            task,
            event_rx,
        }
    }

    async fn event(&mut self) -> EmulationEvent {
        let event = self.event_rx.recv().await.expect("channel closed");
        if let EmulationEvent::EmulationEnabled = event {
            self.emulation_active.replace(true);
        }
        if let EmulationEvent::EmulationDisabled = event {
            self.emulation_active.replace(false);
        }
        event
    }

    fn consume(&self, event: Event, addr: SocketAddr) {
        // ignore events if emulation is currently disabled
        if self.emulation_active.get() {
            self.request_tx
                .send(ProxyRequest::Input(event, addr))
                .expect("channel closed");
        }
    }

    fn enable_key_lease(&self, addr: SocketAddr, buttons: bool) {
        self.request_tx
            .send(ProxyRequest::EnableKeyLease(addr, buttons))
            .expect("channel closed");
    }

    fn release_keys(&self, addr: SocketAddr) {
        self.request_tx
            .send(ProxyRequest::ReleaseKeys(addr))
            .expect("channel closed");
    }

    fn remove(&self, addr: SocketAddr) {
        self.request_tx
            .send(ProxyRequest::Remove(addr))
            .expect("channel closed");
    }

    fn reenable(&self) {
        self.request_tx
            .send(ProxyRequest::Reenable)
            .expect("channel closed");
    }

    async fn terminate(&mut self) {
        self.exit_requested.replace(true);
        self.request_tx
            .send(ProxyRequest::Terminate)
            .expect("channel closed");
        let _ = (&mut self.task).await;
    }
}

struct EmulationTask {
    backend: Option<input_emulation::Backend>,
    exit_requested: Rc<Cell<bool>>,
    request_rx: Receiver<ProxyRequest>,
    event_tx: Sender<EmulationEvent>,
    handles: HashMap<SocketAddr, EmulationHandle>,
    key_leases: HashMap<SocketAddr, KeyLeaseReceiver>,
    button_leases: HashMap<SocketAddr, KeyLeaseReceiver>,
    next_id: EmulationHandle,
}

impl EmulationTask {
    async fn run(mut self) {
        loop {
            if let Err(e) = self.do_emulation().await {
                log::warn!("input emulation exited: {e}");
            }
            if self.exit_requested.get() {
                break;
            }
            // wait for reenable request
            loop {
                match self.request_rx.recv().await.expect("channel closed") {
                    ProxyRequest::Reenable => break,
                    ProxyRequest::Terminate => return,
                    ProxyRequest::Input(..) => { /* emulation inactive => ignore */ }
                    ProxyRequest::ReleaseKeys(addr) => {
                        clear_leases(&mut self.key_leases, &mut self.button_leases, addr);
                    }
                    ProxyRequest::EnableKeyLease(addr, buttons) => {
                        self.key_leases.entry(addr).or_default();
                        if buttons {
                            self.button_leases.entry(addr).or_default();
                        }
                    }
                    ProxyRequest::Remove(addr) => {
                        self.key_leases.remove(&addr);
                        self.button_leases.remove(&addr);
                    }
                }
            }
        }
    }

    async fn do_emulation(&mut self) -> Result<(), InputEmulationError> {
        log::info!("creating input emulation ...");
        let mut emulation = tokio::select! {
            r = InputEmulation::new(self.backend) => r?,
            // allow termination event while requesting input emulation
            _ = wait_for_termination(&mut self.request_rx, &mut self.key_leases, &mut self.button_leases) => return Ok(()),
        };

        // used to send enabled and disabled events
        let _emulation_guard = DropGuard::new(
            self.event_tx.clone(),
            EmulationEvent::EmulationEnabled,
            EmulationEvent::EmulationDisabled,
        );

        for lease in self
            .key_leases
            .values_mut()
            .chain(self.button_leases.values_mut())
        {
            lease.clear_held();
        }

        // create active handles
        if let Err(e) = self.create_clients(&mut emulation).await {
            emulation.terminate().await;
            return Err(e);
        }

        let res = self.do_emulation_session(&mut emulation).await;
        // FIXME replace with async drop when stabilized
        emulation.terminate().await;
        res
    }

    async fn create_clients(
        &mut self,
        emulation: &mut InputEmulation,
    ) -> Result<(), InputEmulationError> {
        for handle in self.handles.values() {
            tokio::select! {
                _ = emulation.create(*handle) => {},
                _ = wait_for_termination(&mut self.request_rx, &mut self.key_leases, &mut self.button_leases) => return Ok(()),
            }
        }
        Ok(())
    }

    async fn do_emulation_session(
        &mut self,
        emulation: &mut InputEmulation,
    ) -> Result<(), InputEmulationError> {
        let mut key_lease_scan = tokio::time::interval(KEY_LEASE_SCAN_INTERVAL);
        key_lease_scan.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                e = self.request_rx.recv() => match e.expect("channel closed") {
                    ProxyRequest::Input(event, addr) => {
                        let event = match event {
                            Event::Keyboard(KeyboardEvent::Key { time, key, state }) => {
                                if let Some(key_lease) = self.key_leases.get_mut(&addr) {
                                    match key_lease.observe(time, key, state, Instant::now()) {
                                        KeyEventDecision::Forward => {}
                                        KeyEventDecision::RefreshOnly => continue,
                                        KeyEventDecision::Drop => {
                                            log::trace!("{addr}: dropping stale key event key={key} time={time}");
                                            continue;
                                        }
                                    }
                                }
                                Event::Keyboard(KeyboardEvent::Key { time, key, state })
                            }
                            Event::Pointer(PointerEvent::Button { time, button, state }) => {
                                if let Some(button_lease) = self.button_leases.get_mut(&addr) {
                                    match button_lease.observe(time, button, u8::from(state != 0), Instant::now()) {
                                        KeyEventDecision::Forward => {}
                                        KeyEventDecision::RefreshOnly => continue,
                                        KeyEventDecision::Drop => {
                                            log::trace!("{addr}: dropping stale button event button={button} time={time}");
                                            continue;
                                        }
                                    }
                                }
                                Event::Pointer(PointerEvent::Button { time, button, state })
                            }
                            event => event,
                        };
                        let handle = match self.handles.get(&addr) {
                            Some(&handle) => handle,
                            None => {
                                let handle = self.next_id;
                                self.next_id += 1;
                                emulation.create(handle).await;
                                self.handles.insert(addr, handle);
                                handle
                            }
                        };
                        emulation.consume(event, handle).await?;
                    },
                    ProxyRequest::ReleaseKeys(addr) => {
                        clear_leases(&mut self.key_leases, &mut self.button_leases, addr);
                        if let Some(&handle) = self.handles.get(&addr) {
                            if let Err(e) = emulation.release_keys(handle).await {
                                log::warn!("failed to release keys for {addr}: {e}");
                            }
                        }
                    }
                    ProxyRequest::EnableKeyLease(addr, buttons) => {
                        let new_keys = !self.key_leases.contains_key(&addr);
                        let new_buttons = buttons && !self.button_leases.contains_key(&addr);
                        if new_keys {
                            self.key_leases.insert(addr, KeyLeaseReceiver::default());
                        }
                        if new_buttons {
                            self.button_leases.insert(addr, KeyLeaseReceiver::default());
                        }
                        // Leases only cover input seen after negotiation:
                        // drop anything held from before it.
                        if new_keys || new_buttons {
                            if let Some(&handle) = self.handles.get(&addr) {
                                emulation.release_keys(handle).await?;
                            }
                        }
                    }
                    ProxyRequest::Remove(addr) => {
                        self.key_leases.remove(&addr);
                        self.button_leases.remove(&addr);
                        if let Some(handle) = self.handles.remove(&addr) {
                            emulation.destroy(handle).await;
                        }
                    }
                    ProxyRequest::Terminate => break Ok(()),
                    ProxyRequest::Reenable => continue,
                },
                _ = key_lease_scan.tick() => {
                    let now = Instant::now();
                    let mut expired = Vec::new();
                    for (&addr, key_lease) in &mut self.key_leases {
                        let Some(&handle) = self.handles.get(&addr) else {
                            continue;
                        };
                        for key in key_lease.expired_keys(now) {
                            expired.push((addr, handle, key));
                        }
                    }
                    for (addr, handle, key) in expired {
                        log::warn!("releasing stale key lease: {addr}, key={key}");
                        emulation
                            .consume(
                                Event::Keyboard(KeyboardEvent::Key { time: 0, key, state: 0 }),
                                handle,
                            )
                            .await?;
                    }
                    let mut expired_buttons = Vec::new();
                    for (&addr, button_lease) in &mut self.button_leases {
                        let Some(&handle) = self.handles.get(&addr) else {
                            continue;
                        };
                        for button in button_lease.expired_keys(now) {
                            expired_buttons.push((addr, handle, button));
                        }
                    }
                    for (addr, handle, button) in expired_buttons {
                        log::warn!("releasing stale button lease: {addr}, button={button}");
                        emulation
                            .consume(
                                Event::Pointer(PointerEvent::Button { time: 0, button, state: 0 }),
                                handle,
                            )
                            .await?;
                    }
                },
            }
        }
    }
}

fn to_ipc_pos(pos: Position) -> lan_mouse_ipc::Position {
    match pos {
        Position::Left => lan_mouse_ipc::Position::Left,
        Position::Right => lan_mouse_ipc::Position::Right,
        Position::Top => lan_mouse_ipc::Position::Top,
        Position::Bottom => lan_mouse_ipc::Position::Bottom,
    }
}

fn clear_leases(
    key_leases: &mut HashMap<SocketAddr, KeyLeaseReceiver>,
    button_leases: &mut HashMap<SocketAddr, KeyLeaseReceiver>,
    addr: SocketAddr,
) {
    for leases in [key_leases, button_leases] {
        if let Some(lease) = leases.get_mut(&addr) {
            lease.clear_held();
        }
    }
}

async fn wait_for_termination(
    rx: &mut Receiver<ProxyRequest>,
    key_leases: &mut HashMap<SocketAddr, KeyLeaseReceiver>,
    button_leases: &mut HashMap<SocketAddr, KeyLeaseReceiver>,
) {
    loop {
        match rx.recv().await.expect("channel closed") {
            ProxyRequest::Terminate => return,
            ProxyRequest::Input(_, _) => continue,
            ProxyRequest::ReleaseKeys(addr) => clear_leases(key_leases, button_leases, addr),
            ProxyRequest::EnableKeyLease(addr, buttons) => {
                key_leases.entry(addr).or_default();
                if buttons {
                    button_leases.entry(addr).or_default();
                }
            }
            ProxyRequest::Remove(addr) => {
                key_leases.remove(&addr);
                button_leases.remove(&addr);
            }
            ProxyRequest::Reenable => continue,
        }
    }
}

struct DropGuard<T> {
    tx: Sender<T>,
    on_drop: Option<T>,
}

impl<T> DropGuard<T> {
    fn new(tx: Sender<T>, on_new: T, on_drop: T) -> Self {
        tx.send(on_new).expect("channel closed");
        let on_drop = Some(on_drop);
        Self { tx, on_drop }
    }
}

impl<T> Drop for DropGuard<T> {
    fn drop(&mut self) {
        self.tx
            .send(self.on_drop.take().expect("item"))
            .expect("channel closed");
    }
}

#[cfg(test)]
mod tests {
    use super::{
        PEER_DISCONNECT_TIMEOUT, PEER_WATCHDOG_INTERVAL, PeerSilenceAction,
        STUCK_KEY_RELEASE_TIMEOUT, peer_silence_action,
    };
    use std::time::Duration;

    #[test]
    fn stale_peer_releases_keys_before_disconnect() {
        assert_eq!(
            peer_silence_action(Duration::from_millis(1251), false),
            PeerSilenceAction::ReleaseKeys
        );
        assert_eq!(
            peer_silence_action(Duration::from_millis(1251), true),
            PeerSilenceAction::None
        );
        assert_eq!(
            peer_silence_action(Duration::from_millis(4001), true),
            PeerSilenceAction::Disconnect
        );
    }

    #[test]
    fn release_latency_remains_tightly_bounded_without_short_disconnect_timeout() {
        assert!(STUCK_KEY_RELEASE_TIMEOUT + PEER_WATCHDOG_INTERVAL <= Duration::from_millis(1250));
        assert!(PEER_DISCONNECT_TIMEOUT >= Duration::from_secs(4));
    }
}
