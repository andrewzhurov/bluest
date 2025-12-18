#![allow(unsafe_code)]
#![allow(missing_docs)]

use super::*;
use crate::android::bindings::android::bluetooth::le::{AdvertisingSet, AdvertisingSetCallback};

pub struct AdvertisingSetCallbackProxy {
    pub start_sender: Sender<bool>,
}

/// Dropping this handle will stop advertising.
pub struct AdHandle {
    m_le_advertiser: Option<Global<BluetoothLeAdvertiser>>,
    ad_callback: Global<AdvertisingSetCallback>,
}

impl AdHandle {
    pub fn new(le_advertiser: Global<BluetoothLeAdvertiser>, ad_callback: Global<AdvertisingSetCallback>) -> Self {
        Self {
            m_le_advertiser: Some(le_advertiser),
            ad_callback,
        }
    }
}

impl Drop for AdHandle {
    fn drop(&mut self) {
        if let Some(le_advertiser) = std::mem::take(&mut self.m_le_advertiser) {
            le_advertiser.vm().with_env(|env| {
                let le_advertiser = le_advertiser.as_ref(env);
                println!("BLE: stopping advertising set!");
                le_advertiser.stopAdvertisingSet(self.ad_callback.clone());
                println!("BLE: stopped adversiting set!");
            });
            // save object from being deleted in VM
            let _ = le_advertiser.into_raw();
        }
    }
}

impl crate::android::bindings::android::bluetooth::le::AdvertisingSetCallbackProxy for AdvertisingSetCallbackProxy {
    fn onAdvertisingSetStarted<'env>(
        &self,
        _env: Env<'env>,
        _arg0: Option<Ref<'env, AdvertisingSet>>,
        _arg1: i32,
        status: i32,
    ) -> () {
        // don't want to bother with Error types here
        let status_res = status == AdvertisingSetCallback::ADVERTISE_SUCCESS;

        if self.start_sender.try_send(status_res).is_err() {
            println!("BLE: ERROR sending AdvertisingSet to caller.");
        }
    }
}
