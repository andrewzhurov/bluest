#![cfg(feature = "l2cap")]

use std::future::Future;
use std::io::{Read, Write};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::{fmt, pin, slice, thread};

use async_channel::TryRecvError;
use futures_lite::io::{AsyncRead, AsyncWrite, BlockOn};
use futures_lite::FutureExt;
use java_spaghetti::{ByteArray, Global, Local, PrimitiveArray, Ref};
use tracing::{debug, trace, warn};

use super::bindings::android::bluetooth::{BluetoothAdapter, BluetoothDevice, BluetoothServerSocket, BluetoothSocket};
use super::device::DeviceImpl;
use super::utils::*;
use super::OptionExt;
use crate::l2cap_channel::PIPE_CAPACITY;
use crate::Result;

/// Pollable listener
/// When polled - schedules bl_socket.accept(), pending until it returns.
/// There's only 1 pending .accept() at a time.
/// Polling multiple times when pending is a noop.
pub struct L2capChannelListener {
    pub psm: u16,
    // represents listener state:
    // []           => listener is idle
    // [true, true] => listener got signaled to .accept()
    // [true]       => listener awaits .accept()
    accept_sender: async_channel::Sender<bool>,
    device_channel_receiver: Pin<Box<async_channel::Receiver<(crate::Device, crate::l2cap_channel::L2capChannel)>>>,
    device_channel_fut: Option<
        Pin<
            Box<
                dyn Future<
                        Output = Result<(crate::Device, crate::l2cap_channel::L2capChannel), async_channel::RecvError>,
                    > + Send,
            >,
        >,
    >,
    bl_server_socket: Global<BluetoothServerSocket>,
}

impl futures_core::Stream for L2capChannelListener {
    type Item = (crate::Device, crate::L2capChannel);

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(device_channel_fut) = self.device_channel_fut.as_mut() {
            trace!("l2cap listener, polling fut");
            match device_channel_fut.poll(cx) {
                Poll::Pending => {
                    trace!("l2cap listener's fut is pending..");
                    Poll::Pending
                }
                Poll::Ready(Ok(device_channel)) => {
                    trace!("l2cap listener's fut is ready, returning device+channel");
                    self.device_channel_fut = None;
                    Poll::Ready(Some(device_channel))
                }
                Poll::Ready(Err(err)) => {
                    trace!("l2cap listener's fut is ready with error, channel's broken, {err:?}, closing");
                    self.device_channel_fut = None;
                    Poll::Ready(None)
                }
            }
        } else {
            debug!("l2cap listener: trying to schedule .accept()");
            match (self.accept_sender.try_send(true), self.accept_sender.try_send(true)) {
                (Ok(()), Ok(())) => {
                    debug!("l2cap listener scheduled .accept()");
                    let receiver = self.device_channel_receiver.clone();
                    let device_channel_fut = async move { receiver.recv().await };
                    self.device_channel_fut = Some(Box::pin(device_channel_fut));
                    self.poll_next(cx) // recur to poll await on fut ^
                }
                _ => {
                    debug!("l2cap listener failed to schedule .accept(), closing");
                    Poll::Ready(None)
                }
            }
        }
    }
}

// listener thread will be dropped on read/write Err to streams
impl Drop for L2capChannelListener {
    fn drop(&mut self) {
        self.bl_server_socket.vm().with_env(|env| {
            let bl_server_socket = self.bl_server_socket.as_local(env);
            match bl_server_socket.close() {
                Ok(()) => debug!("l2cap listener closed"),
                Err(e) => warn!("failed to close l2cap listener: {:?}", e),
            };
        });
    }
}

// On Android, we can't specify PSM to listen to.
// On bluez, manually provided PSM may be already taken.
// Safe strategy: PSM gets dynamically asigned and returned by this fn.
/// Returns `L2capChannelListener`, which contains:
/// 1. Dynamically assigned by Android PSM on which this device listens for incoming channels.
///   (those instantiated by other device to this via `open_l2cap_channel`).
/// 2. Stream of established channels (their corresponding reader and writer halves).
///    All incoming channel are opened.
/// 3. (internal) bl_server_socket, which gets closed when `L2capChannelListener` is dropped.
pub(crate) fn open_l2cap_channel_listener(
    adapter: Ref<BluetoothAdapter>,
    secure: bool,
) -> Result<L2capChannelListener> {
    let _span = tracing::info_span!("open_l2cap_channel_listener").entered();

    debug!("getting bl_server_socket");
    let bl_server_socket = if secure {
        adapter.listenUsingL2capChannel()?.non_null()?
    } else {
        adapter.listenUsingInsecureL2capChannel()?.non_null()?
    };
    debug!("getting bl_server_socket's info");
    let psm_i32 = bl_server_socket.getPsm()?;
    debug!("psm_i32: {psm_i32:?}");
    let psm = bl_server_socket.getPsm()? as u16;
    debug!("psm: {psm:?}");

    let (accept_sender, accept_receiver) = async_channel::bounded::<bool>(2);
    let (device_channel_sender, device_channel_receiver) = async_channel::bounded(1);
    let bl_server_socket_global = bl_server_socket.as_global();

    // listening thread
    debug!("spawninng listener threads");
    let thread_span = tracing::info_span!("l2cap listener");
    thread::spawn(move || {
        bl_server_socket_global.vm().with_env(move |env| {
            let _thread_span = thread_span.entered();
            let bl_server_socket = bl_server_socket_global.as_local(env);

            debug!("thread running!");
            loop {
                // [true, true] => [true]
                if accept_receiver.recv_blocking().is_err() {
                    debug!("accept channel is closed, stopping");
                    break;
                }
                debug!("received poll for .accept()");

                let Ok(Some(bl_socket)) = bl_server_socket.accept() else {
                    debug!("failed to accept, stopping");
                    device_channel_sender.close();
                    break;
                };
                debug!(".accept() ed, got a bl_socket");

                while !bl_socket.isConnected().unwrap() {
                    debug!("bl_socket isn't connected, waiting");
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                debug!("bl_socket connected!");

                let res = (bl_socket_to_device(bl_socket.as_ref()), bl_socket_to_channel(bl_socket));
                if let (Ok(device), Ok(channel)) = res {
                    debug!("established new connection, (blocking) adding it to channel_sender stream");
                    if device_channel_sender.send_blocking((device, channel)).is_err() {
                        debug!("stream has been closed, discarding the newly established connection and stopping");
                        break;
                    }
                    // [true] => []
                    if accept_receiver.recv_blocking().is_err() {
                        debug!("accept channel is closed, stopping");
                        break;
                    }
                    debug!("added new channel to stream, ready to be polled for more");
                } else {
                    debug!("failed to establish new connection, {res:?}");
                }
            }
            debug!("thread exiting!");
        });
    });

    Ok(L2capChannelListener {
        psm,
        accept_sender,
        device_channel_receiver: Box::pin(device_channel_receiver),
        bl_server_socket: bl_server_socket.as_global(),
        device_channel_fut: None,
    })
}

fn bl_socket_to_device(bl_socket: &Ref<BluetoothSocket>) -> Result<crate::Device> {
    let device = bl_socket.getRemoteDevice()?.non_null()?;
    let address = device.getAddress()?.non_null()?.to_string_lossy();
    Ok(crate::Device(DeviceImpl {
        id: super::DeviceId(address),
        device: device.as_global(),
    }))
}

pub(crate) fn open_l2cap_channel(
    device: Ref<'_, BluetoothDevice>,
    psm: u16,
    // Bluer doesn't do "secure", and bluest aims to be lowest common denominato.
    // We could provide _insecure_ public method for now, as in Android,  adding a secure method later.
    _secure: bool,
) -> Result<crate::l2cap_channel::L2capChannel> {
    let bl_socket = device.createInsecureL2capChannel(psm as _)?.non_null()?;
    bl_socket.connect()?;
    bl_socket_to_channel(bl_socket)
}

fn bl_socket_to_channel(bl_socket: Local<BluetoothSocket>) -> Result<crate::l2cap_channel::L2capChannel> {
    // The L2capCloser closes the l2cap channel when dropped.
    // We put it in an Arc held by both the reader and writer, so it gets dropped
    // when both reader and writer got dropped.
    let closer = Arc::new(L2capCloser {
        bl_socket: bl_socket.as_global(),
    });

    // Unfortunately, Android's API for L2CAP channels is only blocking. Only way to deal with it
    // is to launch two background threads with blocking loops for reading and writing, which communicate
    // with the async Rust world via async channels.
    //
    // The loops stop when either Android returns an error (for example if the channel is closed), or the
    // async channel gets closed because the user dropped the reader or writer structs.
    let (read_receiver, read_sender) = piper::pipe(PIPE_CAPACITY);
    let (write_receiver, write_sender) = piper::pipe(PIPE_CAPACITY);
    let input_stream = bl_socket.getInputStream()?.non_null()?.as_global();
    let output_stream = bl_socket.getOutputStream()?.non_null()?.as_global();

    thread::spawn(move || {
        debug!("l2cap read thread running!");
        let mut read_sender = BlockOn::new(read_sender);

        input_stream.vm().with_env(|env| {
            let stream = input_stream.as_local(env);
            let arr: Local<ByteArray> = ByteArray::new(env, 1024);

            loop {
                match stream.read_byte_array(&arr) {
                    Ok(n) if n < 0 => {
                        warn!("failed to read from l2cap channel: {}", n);
                        break;
                    }
                    Err(e) => {
                        warn!("failed to read from l2cap channel: {:?}", e);
                        break;
                    }
                    Ok(n) => {
                        let n = n as usize;
                        let mut buf = vec![0u8; n];
                        arr.get_region(0, u8toi8_mut(&mut buf));
                        if let Err(e) = read_sender.write_all(&buf) {
                            warn!("failed to enqueue received l2cap packet: {:?}", e);
                            break;
                        }
                    }
                }
            }
        });

        debug!("l2cap read thread exiting!");
    });

    thread::spawn(move || {
        debug!("l2cap write thread running!");

        let mut write_receiver = BlockOn::new(write_receiver);
        output_stream.vm().with_env(|env| {
            let stream = output_stream.as_local(env);
            let mut buf = vec![0; PIPE_CAPACITY];

            loop {
                match write_receiver.read(&mut buf) {
                    Err(e) => {
                        warn!("failed to dequeue l2cap packet to send: {:?}", e);
                        break;
                    }
                    Ok(0) => {
                        trace!("Stream ended");
                        break;
                    }
                    Ok(packet) => {
                        let b = ByteArray::new_from(env, u8toi8(&buf[..packet]));
                        if let Err(e) = stream.write_byte_array(b) {
                            warn!("failed to write to l2cap channel: {:?}", e);
                            break;
                        };
                    }
                }
            }
        });

        debug!("l2cap write thread exiting!");
    });

    Ok(crate::L2capChannel {
        reader: L2capChannelReader {
            m_closer: Some(closer.clone()),
            m_stream: Some(read_receiver),
        },
        writer: L2capChannelWriter {
            m_closer: Some(closer),
            m_stream: Some(write_sender),
        },
    })
}

/// Utility struct to close the channel on drop.
pub(super) struct L2capCloser {
    bl_socket: Global<BluetoothSocket>,
}

impl L2capCloser {
    fn close(&self) {
        self.bl_socket.vm().with_env(|env| {
            let bl_socket = self.bl_socket.as_local(env);
            match bl_socket.close() {
                Ok(()) => debug!("l2cap bl_socket closed"),
                Err(e) => warn!("failed to close bl_socket: {:?}", e),
            };
        });
    }
}

impl Drop for L2capCloser {
    fn drop(&mut self) {
        self.close()
    }
}

pub struct L2capChannelReader {
    // None - channel got dropped, can't read, the other half may be alive tho.
    m_stream: Option<piper::Reader>,
    // None - closer got dropped, on both closers drop channel is closed.
    m_closer: Option<Arc<L2capCloser>>,
}

impl L2capChannelReader {
    pub async fn close(&mut self) -> Result<()> {
        let _ = std::mem::take(&mut self.m_stream);
        let _ = std::mem::take(&mut self.m_closer);
        Ok(())
    }
}

impl AsyncRead for L2capChannelReader {
    fn poll_read(mut self: pin::Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<std::io::Result<usize>> {
        let Some(stream) = self.m_stream.as_mut() else {
            return Poll::Ready(Ok(0));
        };
        let stream_pin = pin::pin!(stream);
        stream_pin.poll_read(cx, buf)
    }
}

impl fmt::Debug for L2capChannelReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("L2capChannelReader")
    }
}

pub struct L2capChannelWriter {
    // None - channel got dropped, can't write, the other half may be alive tho.
    m_stream: Option<piper::Writer>,
    // None - closer got dropped, on both closers drop channel is closed.
    m_closer: Option<Arc<L2capCloser>>,
}

impl L2capChannelWriter {
    pub async fn close(&mut self) -> Result<()> {
        let _ = std::mem::take(&mut self.m_stream);
        let _ = std::mem::take(&mut self.m_closer);
        Ok(())
    }
}

impl AsyncWrite for L2capChannelWriter {
    fn poll_write(mut self: pin::Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        let Some(stream) = self.m_stream.as_mut() else {
            return Poll::Ready(Ok(0));
        };
        let stream_pin = pin::pin!(stream);
        let ret = stream_pin.poll_write(cx, buf);
        ret
    }

    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<std::io::Result<()>> {
        let Some(stream) = self.m_stream.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let stream_pin = pin::pin!(stream);
        stream_pin.poll_flush(cx)
    }

    fn poll_close(mut self: pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let Some(stream) = self.m_stream.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let stream_pin = pin::pin!(stream);
        let r = stream_pin.poll_close(cx);
        self.close();
        r
    }
}

impl fmt::Debug for L2capChannelWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("L2capChannelWriter")
    }
}
