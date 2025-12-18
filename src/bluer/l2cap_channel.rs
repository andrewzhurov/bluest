#![cfg(feature = "l2cap")]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use std::{fmt, pin};

use bluer::l2cap::stream::{OwnedReadHalf, OwnedWriteHalf};
use bluer::l2cap::{SocketAddr, StreamListener};
use bluer::{Address, AddressType};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::sleep;
use tracing::{info, trace};

use crate::error::ErrorKind;
use crate::{Device, Result};

pub struct L2capChannelListener {
    pub addr: [u8; 6],
    pub psm: u16,
    session: Arc<bluer::Session>,
    adapter: bluer::Adapter,
    listener: Arc<StreamListener>,
    ready_stream_fut: Option<Pin<Box<dyn Future<Output = Result<bluer::l2cap::Stream>> + Send>>>,
}

impl futures_core::Stream for L2capChannelListener {
    type Item = (crate::Device, crate::l2cap_channel::L2capChannel);

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(ready_stream_fut) = self.ready_stream_fut.as_mut() {
            trace!("l2cap listener's ready_stream_fut is found, polling it..");
            match ready_stream_fut.as_mut().poll(cx) {
                Poll::Pending => {
                    trace!("l2cap listener's ready_stream_fut is pending..");
                    Poll::Pending
                }
                Poll::Ready(Err(e)) => {
                    info!("l2cap listener's ready_stream_fut is ready with err, polling for next stream, {e:?}");
                    self.ready_stream_fut = None;
                    self.poll_next(cx)
                }
                Poll::Ready(Ok(ready_stream)) => {
                    info!("l2cap listener's ready_stream_fut is ready, returning established (device, channel) ");
                    self.ready_stream_fut = None;
                    let peer_addr = ready_stream.peer_addr().unwrap().addr;
                    let device = Device::new(self.session.clone(), &self.adapter, peer_addr).unwrap(); // todo error handle
                    info!("{device:?}");
                    let (orh, owh) = ready_stream.into_split();
                    let channel = crate::l2cap_channel::L2capChannel {
                        reader: L2capChannelReader { m_orh: Some(orh) },
                        writer: L2capChannelWriter { m_owh: Some(owh) },
                    };
                    Poll::Ready(Some((device, channel)))
                }
            }
        } else {
            match self.listener.poll_accept(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(e)) => {
                    trace!("l2cap listener's fut is ready with error, channel's broken, {e:?}, closing");
                    Poll::Ready(None)
                }
                Poll::Ready(Ok((stream, _addr))) => {
                    let ready_stream_fut = async move { await_stream_ready(stream).await };
                    self.ready_stream_fut = Some(Box::pin(ready_stream_fut));
                    self.poll_next(cx) // recur to poll ready_stream_fut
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
    let listener = StreamListener::bind(local_sa).await.unwrap();

    // let adapter_addr = adapter.address().await?;
    // let adapter_addr_type = adapter.address_type().await?;
    // info!("adapter_addr_type: {adapter_addr_type:?}");
    // let local_sa = SocketAddr::new(adapter_addr, adapter_addr_type, 0);
    // info!("local_sa: {local_sa:?}");
    // let listener = StreamListener::bind(local_sa).await.unwrap(); // TODO error handle

    let psm = listener.as_ref().local_addr().unwrap().psm;
    let addr = listener.as_ref().local_addr().unwrap().addr.0;

    Ok(L2capChannelListener {
        addr,
        psm,
        session,
        adapter,
        listener: Arc::new(listener),
        ready_stream_fut: None,
    })
}

/// Awaits until the channel is ready, otherwise it may error on read/write,
/// via a workaround described here: https://github.com/bluez/bluer/issues/163#issuecomment-2692664288
/// Enhanced with timeout, so it doesn't hang endlessly, instead returns an error on timeout.
async fn await_stream_ready(stream: bluer::l2cap::Stream) -> Result<bluer::l2cap::Stream> {
    let started_at = Instant::now();
    let timeout = Duration::from_secs(4);
    while stream.as_ref().send_mtu().is_err() {
        if started_at.elapsed() >= timeout {
            return Err(crate::Error::new(
                ErrorKind::ConnectionFailed,
                None,
                format!("failed to establish l2cap connection in {timeout:?}"),
            ));
        }
        sleep(Duration::from_millis(1)).await;
    }

    Ok(stream)
}

// bluer doesn't do "secure"
pub(crate) async fn open_l2cap_channel(
    address: Address,
    psm: u16,
    secure: bool,
) -> Result<crate::l2cap_channel::L2capChannel> {
    let socket_addr = SocketAddr::new(address, AddressType::LeRandom, psm);
    let stream = bluer::l2cap::Stream::connect(socket_addr).await.unwrap(); // TODO propagate error

    if secure {
        let _ = stream.as_ref().set_security(bluer::l2cap::Security {
            level: bluer::l2cap::SecurityLevel::Medium,
            key_size: 32,
        });
    }

    let ready_stream = await_stream_ready(stream).await?;

    let (orh, owh) = ready_stream.into_split();

    Ok(crate::l2cap_channel::L2capChannel {
        reader: L2capChannelReader { m_orh: Some(orh) },
        writer: L2capChannelWriter { m_owh: Some(owh) },
    })
}

#[derive(Debug)]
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
        // bluer implements tokio's AsyncWrite, which stores filled bytes in ReadBuf,
        // rather than returning it from poll_write as Ok(usize),
        // so we extract it from filled to Ok(usize)
        let poll_res = orh_pin.poll_read(cx, &mut read_buf);
        poll_res.map(|res| res.map(|_| read_buf.filled().len()))
    }
}

#[derive(Debug)]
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
            return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        };
        let owh_pin = pin::pin!(owh);
        owh_pin.poll_write(cx, buf)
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
