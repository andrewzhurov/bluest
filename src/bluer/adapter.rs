use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bluer::adv::{Advertisement, AdvertisementHandle};
use bluer::AdapterProperty;
use futures_core::Stream;
use futures_lite::StreamExt;

#[cfg(feature = "l2cap")]
use super::l2cap_channel::{L2capChannelReader, L2capChannelWriter};
use crate::error::ErrorKind;
use crate::{
    AdapterEvent, AdvertisementData, AdvertisingDevice, ConnectionEvent, Device, DeviceId, Error, Result, Uuid,
};

#[derive(Default)]
pub struct AdapterConfig {
    /// Name of adapter to use.
    pub adapter_name: Option<String>,
}

/// The system's Bluetooth adapter interface.
///
/// The default adapter for the system may be accessed with the [`Adapter::default()`] method.
#[derive(Debug, Clone)]
pub struct AdapterImpl {
    inner: bluer::Adapter,
    session: Arc<bluer::Session>,
}

impl PartialEq for AdapterImpl {
    fn eq(&self, other: &Self) -> bool {
        self.inner.name() == other.inner.name()
    }
}

impl Eq for AdapterImpl {}

impl std::hash::Hash for AdapterImpl {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.inner.name().hash(state);
    }
}

fn parse_mac(mac_str: &str) -> Result<[u8; 6], String> {
    let parts: Vec<&str> = mac_str.split(':').collect();

    // Verify exact 6 parts
    if parts.len() != 6 {
        return Err(format!("Invalid MAC: expected 6 parts, got {}", parts.len()));
    }

    let mut bytes = [0u8; 6];
    for (i, part) in parts.iter().enumerate() {
        // Verify each part is 2 characters
        if part.len() != 2 {
            return Err(format!("Part '{}' must be 2 characters", part));
        }
        // Parse hexadecimal byte
        bytes[i] = u8::from_str_radix(part, 16).map_err(|e| format!("Invalid hex '{}': {}", part, e))?;
    }
    Ok(bytes)
}

/// Dropping this handle will stop advertising.
pub struct AdHandle(AdvertisementHandle);

impl AdapterImpl {
    /// Creates an interface to the default Bluetooth adapter for the system
    pub async fn default() -> Result<Self> {
        let adapter_impl = Self::with_config(AdapterConfig::default()).await?;
        adapter_impl.inner.set_powered(true).await?;
        Ok(adapter_impl)
    }

    /// Creates an interface to the default Bluetooth adapter for the system
    pub async fn with_config(config: AdapterConfig) -> Result<Self> {
        let session = Arc::new(bluer::Session::new().await?);
        let adapter = if let Some(adapter_name) = config.adapter_name {
            session.adapter(&adapter_name)
        } else {
            session.default_adapter().await
        }?;
        adapter.set_powered(true).await?;
        Ok(AdapterImpl {
            inner: adapter,
            session,
        })
    }

    /// A stream of [`AdapterEvent`] which allows the application to identify when the adapter is enabled or disabled.
    pub async fn events(&self) -> Result<impl Stream<Item = Result<AdapterEvent>> + Send + Unpin + '_> {
        let stream = self.inner.events().await?;
        Ok(stream.filter_map(|event| match event {
            bluer::AdapterEvent::PropertyChanged(AdapterProperty::Powered(true)) => Some(Ok(AdapterEvent::Available)),
            bluer::AdapterEvent::PropertyChanged(AdapterProperty::Powered(false)) => {
                Some(Ok(AdapterEvent::Unavailable))
            }
            _ => None,
        }))
    }

    /// Asynchronously blocks until the adapter is available
    pub async fn wait_available(&self) -> Result<()> {
        let events = self.events();
        if !self.inner.is_powered().await? {
            events
                .await?
                .skip_while(|x| x.is_ok() && !matches!(x, Ok(AdapterEvent::Available)))
                .next()
                .await
                .ok_or_else(|| Error::new(ErrorKind::Internal, None, "adapter event stream closed unexpectedly"))??;
        }
        Ok(())
    }

    /// Check if the adapter is available
    pub async fn is_available(&self) -> Result<bool> {
        Ok(self.inner.is_powered().await?)
    }

    /// Attempts to create the device identified by `id`
    pub async fn open_device(&self, id: &DeviceId) -> Result<Device> {
        Device::new(self.session.clone(), &self.inner, id.0)
    }

    /// Finds all connected Bluetooth LE devices
    pub async fn connected_devices(&self) -> Result<Vec<Device>> {
        let mut devices = Vec::new();
        for device in self
            .inner
            .device_addresses()
            .await?
            .into_iter()
            .filter_map(|addr| Device::new(self.session.clone(), &self.inner, addr).ok())
        {
            if device.is_connected().await {
                devices.push(device);
            }
        }

        Ok(devices)
    }

    /// Finds all connected devices providing any service in `services`
    ///
    /// # Panics
    ///
    /// Panics if `services` is empty.
    pub async fn connected_devices_with_services(&self, services: &[Uuid]) -> Result<Vec<Device>> {
        assert!(!services.is_empty());

        let devices = self.connected_devices().await?;
        let mut res = Vec::new();
        for device in devices {
            for service in device.0.inner.services().await? {
                if services.contains(&service.uuid().await?) {
                    res.push(device);
                    break;
                }
            }
        }

        Ok(res)
    }

    /// Starts scanning for Bluetooth advertising packets.
    ///
    /// Returns a stream of [`AdvertisingDevice`] structs which contain the data from the advertising packet and the
    /// [`Device`] which sent it. Scanning is automatically stopped when the stream is dropped. Inclusion of duplicate
    /// packets is a platform-specific implementation detail.
    ///
    /// If `services` is not empty, returns advertisements including at least one GATT service with a UUID in
    /// `services`. Otherwise returns all advertisements.
    pub async fn scan<'a>(
        &'a self,
        services: &'a [Uuid],
    ) -> Result<impl Stream<Item = AdvertisingDevice> + Send + Unpin + 'a> {
        Ok(self
            .inner
            .discover_devices()
            .await?
            .then(move |event| {
                Box::pin(async move {
                    match event {
                        bluer::AdapterEvent::DeviceAdded(addr) => {
                            let device = Device::new(self.session.clone(), &self.inner, addr).ok()?;
                            if !device.is_connected().await {
                                let adv_data = device.0.adv_data().await;
                                let rssi = device.rssi().await.ok();
                                Some(AdvertisingDevice { device, adv_data, rssi })
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                })
            })
            .filter_map(|x| x)
            .filter(|x: &AdvertisingDevice| {
                services.is_empty() || x.adv_data.services.iter().any(|y| services.contains(y))
            }))
    }

    // pub fn get_mock_device(&self) -> Device {
    //     Device(super::device::DeviceImpl {
    //         inner: Arc::new(
    //             bluer::Device::new(
    //                 self.session.inner.clone(),
    //                 Arc::new(self.inner.name().to_string()),
    //                 bluer::Address(parse_mac("F4:60:E2:C6:DC:E1").unwrap()),
    //             )
    //             .unwrap(),
    //         ),
    //         session: self.session.clone(),
    //     })
    // }

    pub async fn advertise(&self, ad_data: AdvertisementData) -> Result<AdHandle> {
        let adapter = &self.inner;

        let mut manufacturer_data = BTreeMap::new();
        if let Some(ad_manufacturer_data) = ad_data.manufacturer_data {
            manufacturer_data.insert(ad_manufacturer_data.company_id, ad_manufacturer_data.data);
        }

        let le_advertisement = Advertisement {
            advertisement_type: bluer::adv::Type::Peripheral,
            local_name: ad_data.local_name,
            manufacturer_data,
            service_uuids: ad_data.services.into_iter().collect(),
            service_data: ad_data.service_data.into_iter().collect(),
            tx_power: ad_data.tx_power_level,
            discoverable: Some(true),
            ..Default::default()
        };

        println!(
            "BLE: Advertising on Bluetooth adapter {} with address {}",
            adapter.name(),
            adapter.address().await?
        );
        println!("{:?}", &le_advertisement);
        let handle = adapter.advertise(le_advertisement).await?;
        println!("BLE: Advertised!");
        Ok(AdHandle(handle))
    }

    /// Finds Bluetooth devices providing any service in `services`.
    ///
    /// Returns a stream of [`Device`] structs with matching connected devices returned first. If the stream is not
    /// dropped before all matching connected devices are consumed then scanning will begin for devices advertising any
    /// of the `services`. Scanning will continue until the stream is dropped. Inclusion of duplicate devices is a
    /// platform-specific implementation detail.
    pub async fn discover_devices<'a>(
        &'a self,
        services: &'a [Uuid],
    ) -> Result<impl Stream<Item = Result<Device>> + Send + Unpin + 'a> {
        Ok(self
            .inner
            .discover_devices()
            .await?
            .then(move |event| {
                Box::pin(async move {
                    match event {
                        bluer::AdapterEvent::DeviceAdded(addr) => {
                            let device = match Device::new(self.session.clone(), &self.inner, addr) {
                                Ok(device) => device,
                                Err(err) => return Some(Err(err)),
                            };

                            if services.is_empty() {
                                Some(Ok(device))
                            } else {
                                match device.0.inner.uuids().await {
                                    Ok(uuids) => {
                                        let uuids = uuids.unwrap_or_default();
                                        if services.iter().any(|x| uuids.contains(x)) {
                                            Some(Ok(device))
                                        } else {
                                            None
                                        }
                                    }
                                    Err(err) => Some(Err(err.into())),
                                }
                            }
                        }
                        _ => None,
                    }
                })
            })
            .filter_map(|x| x))
    }

    /// Connects to the [`Device`]
    pub async fn connect_device(&self, device: &Device) -> Result<()> {
        device.0.inner.connect().await.map_err(Into::into)
    }

    /// Disconnects from the [`Device`]
    pub async fn disconnect_device(&self, device: &Device) -> Result<()> {
        device.0.inner.disconnect().await.map_err(Into::into)
    }

    /// Monitors a device for connection/disconnection events.
    #[inline]
    pub async fn device_connection_events<'a>(
        &'a self,
        device: &'a Device,
    ) -> Result<impl Stream<Item = ConnectionEvent> + Send + Unpin + 'a> {
        let events = device.0.inner.events().await?;
        Ok(events.filter_map(|ev| match ev {
            bluer::DeviceEvent::PropertyChanged(bluer::DeviceProperty::Connected(false)) => {
                Some(ConnectionEvent::Disconnected)
            }
            bluer::DeviceEvent::PropertyChanged(bluer::DeviceProperty::Connected(true)) => {
                Some(ConnectionEvent::Connected)
            }
            _ => None,
        }))
    }

    #[cfg(feature = "l2cap")]
    /// Returns dynamically assigned PSM and a pollable Stream of opened l2cap channels (their read and write halves)
    pub async fn open_l2cap_channel_listener(
        &self,
        secure: bool,
    ) -> Result<crate::sys::l2cap_channel::L2capChannelListener> {
        crate::sys::l2cap_channel::open_l2cap_channel_listener(self.session.clone(), self.inner.clone(), secure).await
    }
}
