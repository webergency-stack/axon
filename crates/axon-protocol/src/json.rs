pub use webergency_stack_core::codec::{ConfigValue as Value, FromJson, ToJson, parse_json};
pub use webergency_stack_core::error::CodecError;
pub use webergency_stack_core::json;

pub fn to_vec<T: ToJson + ?Sized>(val: &T) -> Result<Vec<u8>, String> {
    Ok(webergency_stack_core::codec::json::to_vec(val))
}

pub fn to_string<T: ToJson + ?Sized>(val: &T) -> Result<String, String> {
    Ok(webergency_stack_core::codec::json::to_string(val))
}

pub fn to_string_pretty<T: ToJson + ?Sized>(val: &T) -> Result<String, String> {
    Ok(webergency_stack_core::codec::json::to_string_pretty(val))
}

pub fn from_slice<T: FromJson>(bytes: &[u8]) -> Result<T, String> {
    webergency_stack_core::codec::json::from_slice(bytes).map_err(|e| e.to_string())
}

pub fn from_str<T: FromJson>(s: &str) -> Result<T, String> {
    webergency_stack_core::codec::json::from_str(s).map_err(|e| e.to_string())
}

pub fn from_value<T: FromJson>(val: Value) -> Result<T, String> {
    webergency_stack_core::codec::json::from_value(&val).map_err(|e| e.to_string())
}

pub fn to_value<T: ToJson + ?Sized>(val: &T) -> Result<Value, String> {
    Ok(webergency_stack_core::codec::json::to_value(val))
}
