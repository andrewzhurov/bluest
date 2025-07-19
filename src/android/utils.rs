use std::slice;

use java_spaghetti::{Env, Local};
use uuid::Uuid;

use super::bindings::android::os::ParcelUuid;
use super::bindings::java::lang::String as JString;
use super::bindings::java::util::UUID;

pub fn u8toi8(slice: &[u8]) -> &[i8] {
    let len = slice.len();
    let data = slice.as_ptr() as *const i8;
    // safety: any bit pattern is valid for u8 and i8, so transmuting them is fine.
    unsafe { slice::from_raw_parts(data, len) }
}

pub fn u8toi8_mut(slice: &mut [u8]) -> &mut [i8] {
    let len = slice.len();
    let data = slice.as_mut_ptr() as *mut i8;
    // safety: any bit pattern is valid for u8 and i8, so transmuting them is fine.
    unsafe { slice::from_raw_parts_mut(data, len) }
}

pub fn uuid_to_parcel_uuid(env: Env, uuid: Uuid) -> crate::Result<Local<ParcelUuid>> {
    let service_jstring = JString::from_env_str(env, uuid.to_string());
    let service_juuid = UUID::fromString(env, service_jstring)?.unwrap();
    Ok(ParcelUuid::new(env, service_juuid)?)
}
