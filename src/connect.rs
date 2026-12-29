use crate::client::ClientManager;
use lan_mouse_ipc::{ClientHandle, DEFAULT_PORT};
use lan_mouse_proto::{MAX_EVENT_SIZE, ProtoEvent};
use local_channel::mpsc::{Receiver, Sender, channel};
use std::{
    cell::Cell,
    collections::{HashMap, HashSet},
    io,
    net::SocketAddr,
    rc::Rc,
    sync::Arc,
    time::Duration,
};
use thiserror::Error;
use tokio::{
    net::UdpSocket,
    sync::Mutex,
    task::{JoinSet, spawn_local},
};
use webrtc_dtls::{
    config::{Config, ExtendedMasterSecretType},
    conn::DTLSConn,
    crypto::Certificate,
};
use webrtc_util::Conn;

#[derive(Debug, Error)]
pub(crate) enum LanMouseConnectionError {
    #[error(transparent)]
    Bind(#[from] io::Error),
    #[error(transparent)]
    Dtls(#[from] webrtc_dtls::Error),
    #[error(transparent)]
    Webrtc(#[from] webrtc_util::Error),
    #[error("not connected")]
    NotConnected,
    #[error("emulation is disabled on the target device")]
    TargetEmulationDisabled,
    #[error("Connection timed out")]
    Timeout,
}

type ArcConn = Arc<dyn Conn + Send + Sync>;
/// Every client has its own connection, even if several clients (e.g. one per
/// screen edge) refer to the same device: replies are attributed to a client by
/// the connection they arrive on.
type Connections = Mutex<HashMap<ClientHandle, (SocketAddr, ArcConn)>>;

const DEFAULT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);

async fn connect(
    addr: SocketAddr,
    cert: Certificate,
) -> Result<(Arc<dyn Conn + Sync + Send>, SocketAddr), (SocketAddr, LanMouseConnectionError)> {
    log::info!("connecting to {addr} ...");
    let conn = Arc::new(
        UdpSocket::bind("0.0.0.0:0")
            .await
            .map_err(|e| (addr, e.into()))?,
    );
    conn.connect(addr).await.map_err(|e| (addr, e.into()))?;
    let config = Config {
        certificates: vec![cert],
        server_name: "ignored".to_owned(),
        insecure_skip_verify: true,
        extended_master_secret: ExtendedMasterSecretType::Require,
        ..Default::default()
    };
    let timeout = tokio::time::sleep(DEFAULT_CONNECTION_TIMEOUT);
    tokio::select! {
        _ = timeout => Err((addr, LanMouseConnectionError::Timeout)),
        result = DTLSConn::new(conn, config, true, None) => match result {
            Ok(dtls_conn) => Ok((Arc::new(dtls_conn), addr)),
            Err(e) => Err((addr, e.into())),
        }
    }
}

async fn connect_any(
    addrs: &[SocketAddr],
    cert: Certificate,
) -> Result<(Arc<dyn Conn + Send + Sync>, SocketAddr), LanMouseConnectionError> {
    let mut joinset = JoinSet::new();
    for &addr in addrs {
        joinset.spawn_local(connect(addr, cert.clone()));
    }
    loop {
        match joinset.join_next().await {
            None => return Err(LanMouseConnectionError::NotConnected),
            Some(r) => match r.expect("join error") {
                Ok(conn) => return Ok(conn),
                Err((a, e)) => {
                    log::warn!("failed to connect to {a}: `{e}`")
                }
            },
        };
    }
}

pub(crate) struct LanMouseConnection {
    cert: Certificate,
    client_manager: ClientManager,
    conns: Rc<Connections>,
    connecting: Rc<Mutex<HashSet<ClientHandle>>>,
    recv_rx: Receiver<(ClientHandle, ProtoEvent)>,
    recv_tx: Sender<(ClientHandle, ProtoEvent)>,
}

impl LanMouseConnection {
    pub(crate) fn new(cert: Certificate, client_manager: ClientManager) -> Self {
        let (recv_tx, recv_rx) = channel();
        Self {
            cert,
            client_manager,
            conns: Default::default(),
            connecting: Default::default(),
            recv_rx,
            recv_tx,
        }
    }

    pub(crate) async fn recv(&mut self) -> (ClientHandle, ProtoEvent) {
        self.recv_rx.recv().await.expect("channel closed")
    }

    pub(crate) async fn send(
        &self,
        event: ProtoEvent,
        handle: ClientHandle,
    ) -> Result<(), LanMouseConnectionError> {
        let (buf, len): ([u8; MAX_EVENT_SIZE], usize) = event.into();
        let buf = &buf[..len];
        if let Some(addr) = self.client_manager.active_addr(handle) {
            let conn = {
                let conns = self.conns.lock().await;
                conns.get(&handle).map(|(_, conn)| conn.clone())
            };
            if let Some(conn) = conn {
                if !self.client_manager.alive(handle) {
                    return Err(LanMouseConnectionError::TargetEmulationDisabled);
                }
                match conn.send(buf).await {
                    Ok(_) => {}
                    Err(e) => {
                        log::warn!("client {handle} failed to send: {e}");
                        disconnect(&self.client_manager, handle, addr, &conn, &self.conns).await;
                    }
                }
                log::trace!("{event} >->->->->- {addr}");
                return Ok(());
            }
        }

        // check if we are already trying to connect
        let mut connecting = self.connecting.lock().await;
        if !connecting.contains(&handle) {
            connecting.insert(handle);
            // connect in the background
            spawn_local(connect_to_handle(
                self.client_manager.clone(),
                self.cert.clone(),
                handle,
                self.conns.clone(),
                self.connecting.clone(),
                self.recv_tx.clone(),
            ));
        }
        Err(LanMouseConnectionError::NotConnected)
    }
}

async fn connect_to_handle(
    client_manager: ClientManager,
    cert: Certificate,
    handle: ClientHandle,
    conns: Rc<Connections>,
    connecting: Rc<Mutex<HashSet<ClientHandle>>>,
    tx: Sender<(ClientHandle, ProtoEvent)>,
) -> Result<(), LanMouseConnectionError> {
    log::info!("client {handle} connecting ...");
    // sending did not work, figure out active conn.
    if let Some(addrs) = client_manager.get_ips(handle) {
        let port = client_manager.get_port(handle).unwrap_or(DEFAULT_PORT);
        let addrs = addrs
            .into_iter()
            .map(|a| SocketAddr::new(a, port))
            .collect::<Vec<_>>();
        log::info!("client ({handle}) connecting ... (ips: {addrs:?})");
        let res = connect_any(&addrs, cert).await;
        let (conn, addr) = match res {
            Ok(c) => c,
            Err(e) => {
                connecting.lock().await.remove(&handle);
                return Err(e);
            }
        };
        log::info!("client ({handle}) connected @ {addr}");
        client_manager.set_active_addr(handle, Some(addr));
        conns.lock().await.insert(handle, (addr, conn.clone()));
        connecting.lock().await.remove(&handle);

        let ping_response = Rc::new(Cell::new(false));

        // poll connection for active
        spawn_local(ping_pong(addr, conn.clone(), ping_response.clone()));

        // receiver
        spawn_local(receive_loop(
            client_manager,
            handle,
            addr,
            conn,
            conns,
            tx,
            ping_response,
        ));
        return Ok(());
    }
    connecting.lock().await.remove(&handle);
    Err(LanMouseConnectionError::NotConnected)
}

async fn ping_pong(
    addr: SocketAddr,
    conn: Arc<dyn Conn + Send + Sync>,
    ping_response: Rc<Cell<bool>>,
) {
    loop {
        let (buf, len) = ProtoEvent::Ping.into();

        // send 4 pings, at least one must be answered
        for _ in 0..4 {
            if let Err(e) = conn.send(&buf[..len]).await {
                log::warn!("{addr}: send error `{e}`, closing connection");
                let _ = conn.close().await;
                break;
            }
            log::trace!("PING >->->->->- {addr}");

            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        if !ping_response.replace(false) {
            log::warn!("{addr} did not respond, closing connection");
            let _ = conn.close().await;
            return;
        }
    }
}

async fn receive_loop(
    client_manager: ClientManager,
    handle: ClientHandle,
    addr: SocketAddr,
    conn: Arc<dyn Conn + Send + Sync>,
    conns: Rc<Connections>,
    tx: Sender<(ClientHandle, ProtoEvent)>,
    ping_response: Rc<Cell<bool>>,
) {
    let mut buf = [0u8; MAX_EVENT_SIZE];
    while conn.recv(&mut buf).await.is_ok() {
        if let Ok(event) = buf.try_into() {
            log::trace!("{addr} <==<==<== {event}");
            match event {
                ProtoEvent::Pong(b) => {
                    client_manager.set_active_addr(handle, Some(addr));
                    client_manager.set_alive(handle, b);
                    ping_response.set(true);
                }
                event => tx.send((handle, event)).expect("channel closed"),
            }
        }
    }
    log::warn!("recv error");
    disconnect(&client_manager, handle, addr, &conn, &conns).await;
}

async fn disconnect(
    client_manager: &ClientManager,
    handle: ClientHandle,
    addr: SocketAddr,
    conn: &ArcConn,
    conns: &Connections,
) {
    log::warn!("client ({handle}) @ {addr} connection closed");
    let mut conns = conns.lock().await;
    // the client may have reconnected in the meantime
    if conns
        .get(&handle)
        .is_some_and(|(_, c)| Arc::ptr_eq(c, conn))
    {
        conns.remove(&handle);
        client_manager.set_active_addr(handle, None);
    }
    let active: Vec<SocketAddr> = conns.values().map(|(addr, _)| *addr).collect();
    log::info!("active connections: {active:?}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::ConfigClient,
        crypto,
        listen::{LanMouseListener, ListenEvent},
    };
    use futures::StreamExt;
    use lan_mouse_ipc::Position;
    use std::sync::RwLock;
    use tokio::{task::LocalSet, time::timeout};

    fn enter(pos: Position) -> ProtoEvent {
        ProtoEvent::Enter(match pos {
            Position::Left => lan_mouse_proto::Position::Left,
            _ => lan_mouse_proto::Position::Right,
        })
    }

    /// The same device on two sides: each client must get its own replies.
    #[tokio::test]
    async fn clients_with_same_address_do_not_share_a_connection() {
        const PORT: u16 = 42431;
        LocalSet::new()
            .run_until(async {
                let cert = Certificate::generate_self_signed(["ignored".to_owned()]).unwrap();
                let fingerprint = crypto::certificate_fingerprint(&cert);
                let authorized = HashMap::from([(fingerprint, "test".to_owned())]);
                let mut listener =
                    LanMouseListener::new(PORT, cert.clone(), Arc::new(RwLock::new(authorized)))
                        .await
                        .unwrap();
                // answer like a device with enabled emulation
                spawn_local(async move {
                    while let Some(event) = listener.next().await {
                        if let ListenEvent::Msg { event, addr } = event {
                            match event {
                                ProtoEvent::Ping => {
                                    listener.reply(addr, ProtoEvent::Pong(true)).await
                                }
                                ProtoEvent::Enter(_) => {
                                    listener.reply(addr, ProtoEvent::Ack(0)).await
                                }
                                _ => {}
                            }
                        }
                    }
                });

                let client_manager = ClientManager::default();
                let positions = [Position::Left, Position::Right];
                let handles = positions.map(|pos| {
                    client_manager.add_with_config(ConfigClient {
                        ips: HashSet::from(["127.0.0.1".parse().unwrap()]),
                        hostname: None,
                        port: PORT,
                        pos,
                        active: true,
                        enter_hook: None,
                    })
                });
                let mut conn = LanMouseConnection::new(cert, client_manager);

                // connect both before using either of them
                for (handle, pos) in handles.into_iter().zip(positions) {
                    timeout(Duration::from_secs(20), async {
                        while conn.send(enter(pos), handle).await.is_err() {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    })
                    .await
                    .expect("connected");
                    let (from, _) = timeout(Duration::from_secs(5), conn.recv()).await.unwrap();
                    assert_eq!(from, handle);
                }
                assert_eq!(conn.conns.lock().await.len(), 2);

                // go back and forth between both sides
                for _ in 0..3 {
                    for (handle, pos) in handles.into_iter().zip(positions) {
                        conn.send(enter(pos), handle).await.unwrap();
                        let (from, event) =
                            timeout(Duration::from_secs(5), conn.recv()).await.unwrap();
                        assert!(matches!(event, ProtoEvent::Ack(_)));
                        assert_eq!(from, handle);
                    }
                }
            })
            .await;
    }
}
