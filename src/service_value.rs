use crate::{parse_signature, SignatureType, Value};

/// Converts a Rust service argument to and from one AllJoyn body value.
pub trait AllJoynValue: Sized {
    fn signature() -> String;
    fn from_value(value: Value) -> Result<Self, String>;
    fn into_value(self) -> Result<Value, String>;
}

/// Converts one method return value into its wire signature and body values.
pub trait AllJoynOutput {
    fn signature() -> String;
    fn into_values(self) -> Result<Vec<Value>, String>;
}

impl AllJoynOutput for () {
    fn signature() -> String {
        String::new()
    }

    fn into_values(self) -> Result<Vec<Value>, String> {
        Ok(Vec::new())
    }
}

impl<T: AllJoynValue> AllJoynOutput for T {
    fn signature() -> String {
        T::signature()
    }

    fn into_values(self) -> Result<Vec<Value>, String> {
        Ok(vec![self.into_value()?])
    }
}

macro_rules! scalar_value {
    ($rust_type:ty, $signature:literal, $variant:ident) => {
        impl AllJoynValue for $rust_type {
            fn signature() -> String {
                $signature.to_owned()
            }

            fn from_value(value: Value) -> Result<Self, String> {
                match value {
                    Value::$variant(value) => Ok(value),
                    _ => Err(concat!("expected AllJoyn ", $signature).to_owned()),
                }
            }

            fn into_value(self) -> Result<Value, String> {
                Ok(Value::$variant(self))
            }
        }
    };
}

scalar_value!(u8, "y", Byte);
scalar_value!(bool, "b", Boolean);
scalar_value!(i16, "n", Int16);
scalar_value!(u16, "q", UInt16);
scalar_value!(i32, "i", Int32);
scalar_value!(u32, "u", UInt32);
scalar_value!(i64, "x", Int64);
scalar_value!(u64, "t", UInt64);
scalar_value!(f64, "d", Double);
scalar_value!(String, "s", String);

impl<T: AllJoynValue> AllJoynValue for Vec<T> {
    fn signature() -> String {
        format!("a{}", T::signature())
    }

    fn from_value(value: Value) -> Result<Self, String> {
        let Value::Array {
            element_type,
            values,
        } = value
        else {
            return Err("expected an AllJoyn array".to_owned());
        };
        let expected = parse_single_type(&T::signature())?;
        if element_type != expected {
            return Err("array element signature does not match the Rust type".to_owned());
        }
        values.into_iter().map(T::from_value).collect()
    }

    fn into_value(self) -> Result<Value, String> {
        let element_type = parse_single_type(&T::signature())?;
        let values = self
            .into_iter()
            .map(AllJoynValue::into_value)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Value::Array {
            element_type,
            values,
        })
    }
}

fn parse_single_type(signature: &str) -> Result<SignatureType, String> {
    let mut types = parse_signature(signature).map_err(|error| error.to_string())?;
    if types.len() != 1 {
        return Err("AllJoyn values must have exactly one complete signature".to_owned());
    }
    Ok(types.remove(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_scalars_and_homogeneous_arrays() {
        assert_eq!(u32::from_value(Value::UInt32(9)).unwrap(), 9);
        assert_eq!(
            vec![1u16, 2, 3].into_value().unwrap(),
            Value::Array {
                element_type: SignatureType::UInt16,
                values: vec![Value::UInt16(1), Value::UInt16(2), Value::UInt16(3)],
            }
        );
        assert_eq!(
            Vec::<String>::from_value(Value::Array {
                element_type: SignatureType::String,
                values: vec![Value::String("ok".to_owned())],
            })
            .unwrap(),
            ["ok".to_owned()]
        );
    }

    #[test]
    fn converts_empty_method_outputs() {
        assert_eq!(<() as AllJoynOutput>::signature(), "");
        assert!(().into_values().unwrap().is_empty());
    }
}
