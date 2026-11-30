use std::{
    collections::{BTreeMap, HashMap},
    hash::Hash,
};

use crate::{parse_signature, SignatureType, Value};

/// Converts a Rust service argument to and from one AllJoyn body value.
pub trait AllJoynValue: Sized {
    fn signature() -> String;
    fn from_value(value: Value) -> Result<Self, String>;
    fn into_value(self) -> Result<Value, String>;

    fn output_signature() -> String {
        Self::signature()
    }

    fn output_argument_signatures() -> Vec<String> {
        vec![Self::signature()]
    }

    fn into_output_values(self) -> Result<Vec<Value>, String> {
        Ok(vec![self.into_value()?])
    }

    /// Decodes one or more AllJoyn values into this type.
    ///
    /// The default implementation expects exactly one value. Tuples override it
    /// to accept one value per element, matching the flat signature used by
    /// multiple method outputs and signal arguments.
    fn from_output_values(values: Vec<Value>) -> Result<Self, String> {
        let mut values = values.into_iter();
        let value = values
            .next()
            .ok_or_else(|| "missing AllJoyn output value".to_owned())?;
        if values.next().is_some() {
            return Err("expected exactly one AllJoyn output value".to_owned());
        }
        Self::from_value(value)
    }
}

/// Converts one method return value into its wire signature and body values.
pub trait AllJoynOutput: Sized {
    fn signature() -> String;
    fn into_values(self) -> Result<Vec<Value>, String>;

    /// Decodes the values received in a method return or signal body.
    fn from_values(values: Vec<Value>) -> Result<Self, String>;

    fn argument_signatures() -> Vec<String> {
        let signature = Self::signature();
        if signature.is_empty() {
            Vec::new()
        } else {
            vec![signature]
        }
    }
}

/// Marks an AllJoyn value type that is valid as a dictionary key.
pub trait AllJoynDictKey: AllJoynValue {}

/// A dynamically typed AllJoyn variant.
#[derive(Debug, Clone, PartialEq)]
pub struct AllJoynVariant {
    signature: SignatureType,
    value: Box<Value>,
}

impl AllJoynVariant {
    pub fn new<T: AllJoynValue>(value: T) -> Result<Self, String> {
        Ok(Self {
            signature: parse_single_type(&T::signature())?,
            value: Box::new(value.into_value()?),
        })
    }

    pub fn signature_type(&self) -> &SignatureType {
        &self.signature
    }

    pub fn into_inner<T: AllJoynValue>(self) -> Result<T, String> {
        let expected = parse_single_type(&T::signature())?;
        if self.signature != expected {
            return Err("variant signature does not match the requested Rust type".to_owned());
        }
        T::from_value(*self.value)
    }
}

impl AllJoynValue for AllJoynVariant {
    fn signature() -> String {
        "v".to_owned()
    }

    fn from_value(value: Value) -> Result<Self, String> {
        match value {
            Value::Variant { signature, value } => Ok(Self { signature, value }),
            _ => Err("expected an AllJoyn variant".to_owned()),
        }
    }

    fn into_value(self) -> Result<Value, String> {
        Ok(Value::Variant {
            signature: self.signature,
            value: self.value,
        })
    }
}

impl AllJoynOutput for () {
    fn signature() -> String {
        String::new()
    }

    fn into_values(self) -> Result<Vec<Value>, String> {
        Ok(Vec::new())
    }

    fn from_values(values: Vec<Value>) -> Result<Self, String> {
        if values.is_empty() {
            Ok(())
        } else {
            Err("expected no AllJoyn output values".to_owned())
        }
    }
}

impl<T: AllJoynValue> AllJoynOutput for T {
    fn signature() -> String {
        T::output_signature()
    }

    fn into_values(self) -> Result<Vec<Value>, String> {
        self.into_output_values()
    }

    fn from_values(values: Vec<Value>) -> Result<Self, String> {
        T::from_output_values(values)
    }

    fn argument_signatures() -> Vec<String> {
        T::output_argument_signatures()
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

macro_rules! tuple_value {
    ($($type:ident => $value:ident),+ $(,)?) => {
        impl<$($type: AllJoynValue),+> AllJoynValue for ($($type,)+) {
            fn signature() -> String {
                format!("({})", [$(<$type as AllJoynValue>::signature()),+].concat())
            }

            fn from_value(value: Value) -> Result<Self, String> {
                let Value::Struct(values) = value else {
                    return Err("expected an AllJoyn struct".to_owned());
                };
                if values.len() != [$(stringify!($type)),+].len() {
                    return Err("AllJoyn struct field count does not match the Rust tuple".to_owned());
                }
                let mut values = values.into_iter();
                Ok((
                    $(
                        <$type as AllJoynValue>::from_value(
                            values.next().ok_or_else(|| "missing AllJoyn struct field".to_owned())?
                        )?,
                    )+
                ))
            }

            fn into_value(self) -> Result<Value, String> {
                let ($($value,)+) = self;
                Ok(Value::Struct(vec![
                    $(<$type as AllJoynValue>::into_value($value)?,)+
                ]))
            }

            fn output_signature() -> String {
                [$(<$type as AllJoynValue>::signature()),+].concat()
            }

            fn output_argument_signatures() -> Vec<String> {
                vec![$(<$type as AllJoynValue>::signature()),+]
            }

            fn into_output_values(self) -> Result<Vec<Value>, String> {
                let ($($value,)+) = self;
                Ok(vec![
                    $(<$type as AllJoynValue>::into_value($value)?,)+
                ])
            }

            fn from_output_values(values: Vec<Value>) -> Result<Self, String> {
                let expected = [$(stringify!($type)),+].len();
                if values.len() != expected {
                    return Err(format!(
                        "expected {expected} AllJoyn output values, received {}",
                        values.len()
                    ));
                }
                let mut values = values.into_iter();
                Ok((
                    $(
                        <$type as AllJoynValue>::from_value(
                            values.next().ok_or_else(|| "missing AllJoyn output value".to_owned())?
                        )?,
                    )+
                ))
            }
        }
    };
}

tuple_value!(A => a, B => b);
tuple_value!(A => a, B => b, C => c);
tuple_value!(A => a, B => b, C => c, D => d);
tuple_value!(A => a, B => b, C => c, D => d, E => e);
tuple_value!(A => a, B => b, C => c, D => d, E => e, F => f);
tuple_value!(A => a, B => b, C => c, D => d, E => e, F => f, G => g);
tuple_value!(A => a, B => b, C => c, D => d, E => e, F => f, G => g, H => h);

macro_rules! dictionary_key {
    ($($rust_type:ty),+ $(,)?) => {
        $(impl AllJoynDictKey for $rust_type {})+
    };
}

dictionary_key!(u8, bool, i16, u16, i32, u32, i64, u64, String);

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

impl<K, V> AllJoynValue for HashMap<K, V>
where
    K: AllJoynDictKey + Eq + Hash,
    V: AllJoynValue,
{
    fn signature() -> String {
        format!("a{{{}{}}}", K::signature(), V::signature())
    }

    fn from_value(value: Value) -> Result<Self, String> {
        from_dictionary(value, |map: &mut HashMap<K, V>, key, value| {
            map.insert(key, value).is_some()
        })
    }

    fn into_value(self) -> Result<Value, String> {
        into_dictionary(self.into_iter())
    }
}

impl<K, V> AllJoynValue for BTreeMap<K, V>
where
    K: AllJoynDictKey + Ord,
    V: AllJoynValue,
{
    fn signature() -> String {
        format!("a{{{}{}}}", K::signature(), V::signature())
    }

    fn from_value(value: Value) -> Result<Self, String> {
        from_dictionary(value, |map: &mut BTreeMap<K, V>, key, value| {
            map.insert(key, value).is_some()
        })
    }

    fn into_value(self) -> Result<Value, String> {
        into_dictionary(self.into_iter())
    }
}

fn from_dictionary<K, V, M>(
    value: Value,
    mut insert: impl FnMut(&mut M, K, V) -> bool,
) -> Result<M, String>
where
    K: AllJoynDictKey,
    V: AllJoynValue,
    M: Default,
{
    let Value::Array {
        element_type,
        values,
    } = value
    else {
        return Err("expected an AllJoyn dictionary".to_owned());
    };
    if element_type != dictionary_entry_type::<K, V>()? {
        return Err("dictionary entry signature does not match the Rust type".to_owned());
    }

    let mut result = M::default();
    for entry in values {
        let Value::DictEntry(key, value) = entry else {
            return Err("expected an AllJoyn dictionary entry".to_owned());
        };
        let key = K::from_value(*key)?;
        let value = V::from_value(*value)?;
        if insert(&mut result, key, value) {
            return Err("AllJoyn dictionary contains a duplicate key".to_owned());
        }
    }
    Ok(result)
}

fn into_dictionary<K, V>(entries: impl Iterator<Item = (K, V)>) -> Result<Value, String>
where
    K: AllJoynDictKey,
    V: AllJoynValue,
{
    let element_type = dictionary_entry_type::<K, V>()?;
    let values = entries
        .map(|(key, value)| {
            Ok(Value::DictEntry(
                Box::new(key.into_value()?),
                Box::new(value.into_value()?),
            ))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(Value::Array {
        element_type,
        values,
    })
}

fn dictionary_entry_type<K: AllJoynDictKey, V: AllJoynValue>() -> Result<SignatureType, String> {
    let key_type = parse_single_type(&K::signature())?;
    if !matches!(
        key_type,
        SignatureType::Byte
            | SignatureType::Boolean
            | SignatureType::Int16
            | SignatureType::UInt16
            | SignatureType::Int32
            | SignatureType::UInt32
            | SignatureType::Int64
            | SignatureType::UInt64
            | SignatureType::Double
            | SignatureType::String
            | SignatureType::ObjectPath
            | SignatureType::Signature
            | SignatureType::Handle
    ) {
        return Err("AllJoyn dictionary keys must have a basic signature".to_owned());
    }
    Ok(SignatureType::DictEntry(
        Box::new(key_type),
        Box::new(parse_single_type(&V::signature())?),
    ))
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
        assert_eq!(<() as AllJoynOutput>::from_values(Vec::new()).unwrap(), ());
        assert!(<() as AllJoynOutput>::from_values(vec![Value::UInt32(1)]).is_err());
    }

    #[test]
    fn decodes_method_outputs_and_signal_arguments() {
        assert_eq!(
            <String as AllJoynOutput>::from_values(vec![Value::String("ok".to_owned())]).unwrap(),
            "ok"
        );
        assert_eq!(
            <(u32, String) as AllJoynOutput>::from_values(vec![
                Value::UInt32(7),
                Value::String("ready".to_owned()),
            ])
            .unwrap(),
            (7, "ready".to_owned())
        );
        assert!(<(u32, String) as AllJoynOutput>::from_values(vec![Value::UInt32(7)]).is_err());
        assert!(<String as AllJoynOutput>::from_values(Vec::new()).is_err());
        assert!(<String as AllJoynOutput>::from_values(vec![
            Value::String("first".to_owned()),
            Value::String("second".to_owned()),
        ])
        .is_err());
    }

    #[test]
    fn flattens_tuple_method_outputs_but_preserves_tuple_values_as_structs() {
        type Output = (u32, String, Vec<String>);
        let output = (7, "ready".to_owned(), vec!["service".to_owned()]);

        assert_eq!(<Output as AllJoynValue>::signature(), "(usas)");
        assert_eq!(<Output as AllJoynOutput>::signature(), "usas");
        assert_eq!(
            <Output as AllJoynOutput>::into_values(output.clone()).unwrap(),
            [
                Value::UInt32(7),
                Value::String("ready".to_owned()),
                Value::Array {
                    element_type: SignatureType::String,
                    values: vec![Value::String("service".to_owned())],
                },
            ]
        );

        let value = <Output as AllJoynValue>::into_value(output).unwrap();
        assert_eq!(
            <Output as AllJoynValue>::from_value(value).unwrap(),
            (7, "ready".to_owned(), vec!["service".to_owned()])
        );
    }

    #[test]
    fn converts_dictionaries_with_basic_keys_and_complex_values() {
        let map = HashMap::from([("enabled".to_owned(), true), ("ready".to_owned(), false)]);
        assert_eq!(
            <HashMap<String, bool> as AllJoynValue>::signature(),
            "a{sb}"
        );
        let value = map.clone().into_value().unwrap();
        assert_eq!(HashMap::<String, bool>::from_value(value).unwrap(), map);

        let nested = BTreeMap::from([(7u16, vec!["first".to_owned(), "second".to_owned()])]);
        assert_eq!(
            <BTreeMap<u16, Vec<String>> as AllJoynValue>::signature(),
            "a{qas}"
        );
        let value = nested.clone().into_value().unwrap();
        assert_eq!(
            BTreeMap::<u16, Vec<String>>::from_value(value).unwrap(),
            nested
        );
    }

    #[test]
    fn rejects_duplicate_dictionary_keys() {
        let value = Value::Array {
            element_type: SignatureType::DictEntry(
                Box::new(SignatureType::String),
                Box::new(SignatureType::UInt32),
            ),
            values: vec![
                Value::DictEntry(
                    Box::new(Value::String("duplicate".to_owned())),
                    Box::new(Value::UInt32(1)),
                ),
                Value::DictEntry(
                    Box::new(Value::String("duplicate".to_owned())),
                    Box::new(Value::UInt32(2)),
                ),
            ],
        };
        assert!(HashMap::<String, u32>::from_value(value).is_err());
    }

    #[test]
    fn converts_typed_variants_and_checks_the_inner_type() {
        let variant = AllJoynVariant::new(42u32).unwrap();
        assert_eq!(<AllJoynVariant as AllJoynValue>::signature(), "v");
        assert_eq!(
            variant.clone().into_value().unwrap(),
            Value::Variant {
                signature: SignatureType::UInt32,
                value: Box::new(Value::UInt32(42)),
            }
        );
        assert_eq!(variant.into_inner::<u32>().unwrap(), 42);
        assert!(AllJoynVariant::new(42u32)
            .unwrap()
            .into_inner::<String>()
            .is_err());
    }
}
