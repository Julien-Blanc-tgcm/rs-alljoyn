use std::marker::PhantomData;

use crate::{AllJoynOutput, BusError, SignalReceiver};

/// A [`SignalReceiver`] that decodes every matching signal into a typed payload.
///
/// A signal with a single argument uses its Rust type directly. A signal with
/// several arguments uses a tuple, mirroring the output type of a method.
pub struct TypedSignalReceiver<'a, T> {
    receiver: SignalReceiver<'a>,
    marker: PhantomData<fn() -> T>,
}

/// Convenience alias for a typed signal receiver.
pub type Signal<'a, T> = TypedSignalReceiver<'a, T>;

impl<'a, T> TypedSignalReceiver<'a, T> {
    /// Wraps an existing signal receiver. This is used by the client macros.
    #[doc(hidden)]
    pub fn new(receiver: SignalReceiver<'a>) -> Self {
        Self {
            receiver,
            marker: PhantomData,
        }
    }
}

impl<T: AllJoynOutput> TypedSignalReceiver<'_, T> {
    /// Waits for the next matching signal and decodes its arguments.
    pub async fn recv(&mut self) -> Result<T, BusError> {
        let message = self.receiver.recv().await?;
        let values = message.decode_body()?;
        T::from_values(values).map_err(BusError::InvalidServiceValue)
    }

    /// Removes the router match installed for this subscription.
    pub async fn unsubscribe(&mut self) -> Result<(), BusError> {
        self.receiver.unsubscribe().await
    }
}
