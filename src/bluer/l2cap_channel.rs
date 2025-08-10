#![cfg(feature = "l2cap")]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use std::{fmt, pin};

use bluer::l2cap::stream::{OwnedReadHalf, OwnedWriteHalf};
use bluer::l2cap::{Opts, Socket, SocketAddr, StreamListener};
use bluer::{Address, AddressType};
use futures_core::TryFuture;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::sleep;
use tracing::{debug, info, warn};

use crate::error::ErrorKind;
use crate::{Device, Result};

pub struct L2capChannelListener {
    pub addr: [u8; 6],
    pub psm: u16,
    session: Arc<bluer::Session>,
    adapter: bluer::Adapter,
    listener: Arc<StreamListener>,
    accept_fut:
        Option<Pin<Box<dyn Future<Output = Result<(bluer::l2cap::Stream, SocketAddr), std::io::Error>> + Send>>>,
    result_fut: Option<Pin<Box<dyn Future<Output = bluer::l2cap::Stream> + Send>>>,
}

impl futures_core::Stream for L2capChannelListener {
    type Item = (crate::Device, crate::l2cap_channel::L2capChannel);

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(result_fut) = self.result_fut.as_mut() {
            debug!("l2cap listener's result_fut is found, polling it..");
            match result_fut.as_mut().poll(cx) {
                Poll::Pending => {
                    debug!("l2cap listener's result_fut is pending..");
                    Poll::Pending
                }
                Poll::Ready(stream) => {
                    debug!("l2cap listener's result_fut is ready, returning established (device, channel) ");
                    self.accept_fut = None;
                    self.result_fut = None;
                    // let peer_addr = stream.peer_addr().unwrap().addr;
                    let peer_addr = Address::any();
                    // let peer_addr = Address::new(parse_mac("F4:60:E2:C6:DC:E1").unwrap());
                    let device = Device::new(self.session.clone(), &self.adapter, peer_addr).unwrap(); // todo error handle
                    debug!("{device:?}");
                    let (orh, owh) = stream.into_split();
                    let channel = crate::l2cap_channel::L2capChannel {
                        reader: L2capChannelReader { m_orh: Some(orh) },
                        writer: L2capChannelWriter { m_owh: Some(owh) },
                    };
                    Poll::Ready(Some((device, channel)))
                }
            }
        } else {
            if self.accept_fut.is_none() {
                debug!("l2cap listener .accept() future created");
                let listener = self.listener.clone();
                let fut = async move { listener.accept().await };
                self.accept_fut = Some(Box::pin(fut));
            }
            let accept_fut = self.accept_fut.as_mut().unwrap();

            match accept_fut.as_mut().poll(cx) {
                Poll::Ready(Ok((stream, _sa))) => {
                    debug!("l2cap listener .accept() future is ready! Pending on socket stream readiness");
                    let result_fut = async move {
                        let _ = await_sock_stream_ready(stream.as_ref()).await;
                        debug!("l2cap listener's socket stream IS READY");
                        stream
                    };
                    self.accept_fut = None;
                    self.result_fut = Some(Box::pin(result_fut));
                    self.poll_next(cx) // recur to poll result_fut
                }
                Poll::Ready(Err(e)) => {
                    warn!("l2cap listener .accept() future failed to establish channel from incoming open request, nvmd, ready to find some more; err: {e:?}");
                    self.accept_fut = None;
                    self.result_fut = None;
                    self.poll_next(cx) // recur to poll .accept()
                }
                Poll::Pending => {
                    warn!("l2cap listener .acecpt() future is still pending..");
                    Poll::Pending
                }
            }
        }
    }
}

pub(crate) async fn open_l2cap_channel_listener(
    session: Arc<bluer::Session>,
    adapter: bluer::Adapter,
    _secure: bool,
) -> Result<L2capChannelListener> {
    let local_sa = SocketAddr::any_le();

    // let sock_stream = Socket::<bluer::l2cap::Stream>::new_stream().unwrap();
    // let _ = sock_stream.bind(local_sa).unwrap();
    // let mut opts = Opts::default();
    // opts.omtu = 35535;
    // opts.imtu = 35535;
    // opts.flush_to = 0;
    // let _ = sock_stream.set_l2cap_opts(&opts);
    // let listener = sock_stream.listen(1).unwrap();

    let listener = StreamListener::bind(local_sa).await.unwrap();
    let psm = listener.as_ref().local_addr().unwrap().psm;
    let addr = listener.as_ref().local_addr().unwrap().addr.0;
    Ok(L2capChannelListener {
        addr,
        psm,
        session,
        adapter,
        listener: Arc::new(listener),
        accept_fut: None,
        result_fut: None,
    })
}

//       LE L2CAP: LE Connection Request (0x14) ident 7 len 10
//         PSM: 128 (0x0080)
//         Source CID: 80
//         MTU: 65535
//         MPS: 251
//         Credits: 65535
// < ACL Data TX: Handle 24 flags 0x00 dlen 18                                                                    #18 [hci1] 21.121633
//       LE L2CAP: LE Connection Response (0x15) ident 7 len 10
//         Destination CID: 64
//         MTU: 672
//         MPS: 23
//         Credits: 30
//         Result: Connection successful (0x0000)

async fn await_sock_stream_ready(sock_stream: &Socket<bluer::l2cap::Stream>) -> Result<()> {
    debug!("configuring l2cap channel opts");
    // let mut opts = Opts::default();
    // opts.omtu = 65535;
    // opts.imtu = 65535;
    // opts.flush_to = 4;

    // let _ = sock_stream.set_l2cap_opts(&opts);
    // let _ = sock_stream.set_power_forced_active(true);

    let started_at = Instant::now();
    let timeout = Duration::from_secs(4);
    while sock_stream.send_mtu().is_err() {
        if started_at.elapsed() >= timeout {
            return Err(crate::Error::new(
                ErrorKind::ConnectionFailed,
                None,
                format!("failed to establish l2cap connection in {timeout:?}"),
            ));
        }
        sleep(Duration::from_millis(1)).await;
    }

    println!("send_mtu: {:?}", sock_stream.send_mtu());
    println!("recv_mtu: {:?}", sock_stream.recv_mtu());
    // println!("!!!!! l2cap opts: {:?}", sock_stream.l2cap_opts());
    Ok(())
}

// bluer doesn't do "secure"
pub(crate) async fn open_l2cap_channel(
    address: Address,
    psm: u16,
    _secure: bool,
) -> Result<crate::l2cap_channel::L2capChannel> {
    let socket_addr = SocketAddr::new(address, AddressType::LeRandom, psm);

    // let socket = Socket::new_stream().unwrap();
    // let mut opts = bluer::l2cap::Opts::default();
    // opts.omtu = 672;
    // opts.imtu = 1024;
    // opts.flush_to = 65535;

    // opts.mode = 0; // basic mode
    // opts.fcs = 0;
    // opts.max_tx = 0; // infinite

    // opts.txwin_size = 63;

    // let _ = socket.set_l2cap_opts(&opts);
    // let stream = socket.connect(socket_addr).await.unwrap();

    let stream = bluer::l2cap::Stream::connect(socket_addr).await.unwrap();

    // Wait until the channel is ready, otherwise it may error on read/write,
    // workaround described here: https://github.com/bluez/bluer/issues/163#issuecomment-2692664288
    // Enhancing it with timeout, so it doesn't loop endlessly, instead returns an error.
    await_sock_stream_ready(stream.as_ref()).await?;

    let (orh, owh) = stream.into_split();

    Ok(crate::l2cap_channel::L2capChannel {
        reader: L2capChannelReader { m_orh: Some(orh) },
        writer: L2capChannelWriter { m_owh: Some(owh) },
    })
}

pub struct L2capChannelReader {
    // None - channel got closed and dropped, can't read, the other half may be alive tho.
    m_orh: Option<OwnedReadHalf>,
}

impl L2capChannelReader {
    pub async fn close(&mut self) -> Result<()> {
        let _ = std::mem::take(&mut self.m_orh);
        Ok(())
    }
}

impl futures_lite::io::AsyncRead for L2capChannelReader {
    fn poll_read(mut self: pin::Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<std::io::Result<usize>> {
        let Some(orh) = self.m_orh.as_mut() else {
            return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        };
        let orh_pin = pin::pin!(orh);
        let mut read_buf = ReadBuf::new(buf);
        let poll_res = orh_pin.poll_read(cx, &mut read_buf);
        poll_res.map(|res| res.map(|_| read_buf.filled().len()))
    }
}

impl fmt::Debug for L2capChannelReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("L2capChannelReader")
    }
}

pub struct L2capChannelWriter {
    // None - channel got closed and dropped, can't write, the other half may be alive tho.
    m_owh: Option<OwnedWriteHalf>,
}

impl L2capChannelWriter {
    pub async fn close(&mut self) -> Result<()> {
        let _ = std::mem::take(&mut self.m_owh);
        Ok(())
    }
}

impl futures_lite::io::AsyncWrite for L2capChannelWriter {
    fn poll_write(mut self: pin::Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        let Some(owh) = self.m_owh.as_mut() else {
            println!("BLE: poll_write: have no owh!");
            return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        };
        let owh_pin = pin::pin!(owh);
        let res = owh_pin.poll_write(cx, buf);
        println!("BLE: poll_write result: {res:?}");
        res
    }

    fn poll_flush(self: std::pin::Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(())) // it's a no-op in bluer
    }

    fn poll_close(mut self: pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let Some(owh) = self.m_owh.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let owh_pin = pin::pin!(owh);
        owh_pin.poll_shutdown(cx)
    }
}

impl fmt::Debug for L2capChannelWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("L2capChannelWriter")
    }
}
