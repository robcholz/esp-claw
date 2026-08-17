//! Typed Event emission through the internal RPC ingress.

use alloc::string::String;
use core::fmt;
use core::mem::size_of;
use core::pin::Pin;
use core::task::{Context, Poll};

use futures_core::Stream;
use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

use crate::rpc::{
    RpcClient, RpcError, RpcFrame, RpcMessage, RpcMethod, RpcPayloadWriter, RpcResult, RpcStream,
    Streaming, Unary,
};

/// Fixed wire size of one [`InternalEmitFrame`].
pub const INTERNAL_EMIT_FRAME_SIZE: usize = 256;
/// Maximum Event ID bytes carried by the internal ingress header.
pub const INTERNAL_EMIT_EVENT_ID_CAPACITY: usize = 96;
/// Maximum opaque bytes carried by one internal ingress payload frame.
pub const INTERNAL_EMIT_PAYLOAD_CAPACITY: usize = 244;

const INTERNAL_EMIT_VERSION: u8 = 1;
const FRAME_KIND_HEADER: u8 = 1;
const FRAME_KIND_PAYLOAD: u8 = 2;
const CARDINALITY_NONE: u8 = 0;
const CARDINALITY_UNARY: u8 = 1;
const CARDINALITY_STREAMING: u8 = 2;

/// A validated identifier for one Event type.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EventId(String);

impl EventId {
    /// Returns this Event ID as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for EventId {
    type Error = EventIdError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_from(String::from(value))
    }
}

impl TryFrom<String> for EventId {
    type Error = EventIdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_empty() {
            return Err(EventIdError::Empty);
        }
        for (index, character) in value.char_indices() {
            let valid = character.is_ascii_alphanumeric() || matches!(character, '_' | '-' | '.');
            if !valid {
                return Err(EventIdError::InvalidCharacter { index, character });
            }
        }
        Ok(Self(value))
    }
}

impl AsRef<str> for EventId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for EventId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Failure returned while parsing an [`EventId`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum EventIdError {
    /// Event IDs cannot be empty.
    #[error("Event ID cannot be empty")]
    Empty,
    /// Event IDs contain only ASCII letters, digits, `_`, `-`, and `.`.
    #[error("invalid Event ID character {character:?} at byte {index}")]
    InvalidCharacter {
        /// Byte offset of the invalid character.
        index: usize,
        /// Invalid character found in the input.
        character: char,
    },
}

/// Request cardinality encoded in the internal Event ingress header.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EventCardinality {
    /// Exactly one Event message.
    Unary,
    /// Zero or more Event messages.
    Streaming,
}

impl EventCardinality {
    const fn wire_value(self) -> u8 {
        match self {
            Self::Unary => CARDINALITY_UNARY,
            Self::Streaming => CARDINALITY_STREAMING,
        }
    }

    fn from_wire(value: u8) -> Result<Self, EmitRejection> {
        match value {
            CARDINALITY_UNARY => Ok(Self::Unary),
            CARDINALITY_STREAMING => Ok(Self::Streaming),
            _ => Err(EmitRejection::InvalidCardinality),
        }
    }
}

mod private {
    use super::{EventCardinality, RpcMessage, RpcStream};

    pub trait Sealed {}

    pub trait InputMode<T>
    where
        T: RpcMessage,
    {
        type Input;

        fn cardinality() -> EventCardinality;
        fn into_stream(input: Self::Input) -> RpcStream<T>;
    }
}

/// Type-level input cardinality accepted by one [`Event`].
///
/// This trait is sealed; use RPC's existing [`Unary`] and [`Streaming`]
/// marker types.
pub trait EventInputMode<T>:
    private::Sealed + private::InputMode<T, Input = Self::ClientInput>
where
    T: RpcMessage,
{
    /// Value accepted by [`EventEmitter::emit`].
    type ClientInput;
}

impl private::Sealed for Unary {}

impl<T> private::InputMode<T> for Unary
where
    T: RpcMessage,
{
    type Input = T;

    fn cardinality() -> EventCardinality {
        EventCardinality::Unary
    }

    fn into_stream(input: Self::Input) -> RpcStream<T> {
        RpcStream::new(OnceEventStream { value: Some(input) })
    }
}

impl<T> EventInputMode<T> for Unary
where
    T: RpcMessage,
{
    type ClientInput = T;
}

impl private::Sealed for Streaming {}

impl<T> private::InputMode<T> for Streaming
where
    T: RpcMessage,
{
    type Input = RpcStream<T>;

    fn cardinality() -> EventCardinality {
        EventCardinality::Streaming
    }

    fn into_stream(input: Self::Input) -> RpcStream<T> {
        input
    }
}

impl<T> EventInputMode<T> for Streaming
where
    T: RpcMessage,
{
    type ClientInput = RpcStream<T>;
}

/// Compile-time description of one typed Event.
pub trait Event: 'static {
    /// Stable Event identifier used by Workflow matching.
    const ID: &'static str;

    /// Fixed-layout Event payload message.
    type Message: RpcMessage;

    /// Unary or streaming Event input.
    type Input: EventInputMode<Self::Message>;
}

/// One fixed-layout frame carried by the unique `internal.emit` RPC.
#[repr(C)]
#[derive(Clone, Copy, Debug, Immutable, IntoBytes, KnownLayout, PartialEq, Eq, TryFromBytes)]
pub struct InternalEmitFrame {
    kind: u8,
    version: u8,
    cardinality: u8,
    reserved: u8,
    event_id_length: [u8; 2],
    data_length: [u8; 2],
    message_size: [u8; 4],
    data: [u8; INTERNAL_EMIT_PAYLOAD_CAPACITY],
}

const _: () = assert!(size_of::<InternalEmitFrame>() == INTERNAL_EMIT_FRAME_SIZE);

impl InternalEmitFrame {
    fn new_header(
        event_id: &EventId,
        cardinality: EventCardinality,
        message_size: usize,
    ) -> Result<Self, EmitRejection> {
        let event_id_bytes = event_id.as_str().as_bytes();
        if event_id_bytes.len() > INTERNAL_EMIT_EVENT_ID_CAPACITY {
            return Err(EmitRejection::EventIdTooLong);
        }
        let event_id_length =
            u16::try_from(event_id_bytes.len()).map_err(|_error| EmitRejection::EventIdTooLong)?;
        let message_size =
            u32::try_from(message_size).map_err(|_error| EmitRejection::InvalidMessageSize)?;
        if message_size == 0 {
            return Err(EmitRejection::InvalidMessageSize);
        }
        let mut data = [0; INTERNAL_EMIT_PAYLOAD_CAPACITY];
        let destination = data
            .get_mut(..event_id_bytes.len())
            .ok_or(EmitRejection::EventIdTooLong)?;
        destination.copy_from_slice(event_id_bytes);
        Ok(Self {
            kind: FRAME_KIND_HEADER,
            version: INTERNAL_EMIT_VERSION,
            cardinality: cardinality.wire_value(),
            reserved: 0,
            event_id_length: event_id_length.to_le_bytes(),
            data_length: 0_u16.to_le_bytes(),
            message_size: message_size.to_le_bytes(),
            data,
        })
    }

    fn new_payload(bytes: &[u8]) -> Result<Self, EmitRejection> {
        if bytes.is_empty() || bytes.len() > INTERNAL_EMIT_PAYLOAD_CAPACITY {
            return Err(EmitRejection::InvalidPayloadFrame);
        }
        let data_length =
            u16::try_from(bytes.len()).map_err(|_error| EmitRejection::InvalidPayloadFrame)?;
        let mut data = [0; INTERNAL_EMIT_PAYLOAD_CAPACITY];
        let destination = data
            .get_mut(..bytes.len())
            .ok_or(EmitRejection::InvalidPayloadFrame)?;
        destination.copy_from_slice(bytes);
        Ok(Self {
            kind: FRAME_KIND_PAYLOAD,
            version: INTERNAL_EMIT_VERSION,
            cardinality: CARDINALITY_NONE,
            reserved: 0,
            event_id_length: 0_u16.to_le_bytes(),
            data_length: data_length.to_le_bytes(),
            message_size: 0_u32.to_le_bytes(),
            data,
        })
    }

    /// Decodes this frame as the required first Header frame.
    pub fn header(&self) -> Result<EmitHeader, EmitRejection> {
        if self.kind != FRAME_KIND_HEADER
            || self.version != INTERNAL_EMIT_VERSION
            || self.reserved != 0
            || u16::from_le_bytes(self.data_length) != 0
        {
            return Err(EmitRejection::InvalidHeader);
        }
        let event_id_length = usize::from(u16::from_le_bytes(self.event_id_length));
        if event_id_length == 0 || event_id_length > INTERNAL_EMIT_EVENT_ID_CAPACITY {
            return Err(EmitRejection::InvalidEventId);
        }
        let event_id_bytes = self
            .data
            .get(..event_id_length)
            .ok_or(EmitRejection::InvalidEventId)?;
        let event_id_text =
            core::str::from_utf8(event_id_bytes).map_err(|_error| EmitRejection::InvalidEventId)?;
        let event_id =
            EventId::try_from(event_id_text).map_err(|_error| EmitRejection::InvalidEventId)?;
        if self
            .data
            .get(event_id_length..)
            .is_none_or(|unused| unused.iter().any(|byte| *byte != 0))
        {
            return Err(EmitRejection::InvalidHeader);
        }
        let message_size = usize::try_from(u32::from_le_bytes(self.message_size))
            .map_err(|_error| EmitRejection::InvalidMessageSize)?;
        if message_size == 0 {
            return Err(EmitRejection::InvalidMessageSize);
        }
        Ok(EmitHeader {
            event_id,
            cardinality: EventCardinality::from_wire(self.cardinality)?,
            message_size,
        })
    }

    /// Decodes this frame as one opaque Payload frame.
    pub fn payload(&self) -> Result<&[u8], EmitRejection> {
        if self.kind != FRAME_KIND_PAYLOAD
            || self.version != INTERNAL_EMIT_VERSION
            || self.cardinality != CARDINALITY_NONE
            || self.reserved != 0
            || u16::from_le_bytes(self.event_id_length) != 0
            || u32::from_le_bytes(self.message_size) != 0
        {
            return Err(EmitRejection::InvalidPayloadFrame);
        }
        let length = usize::from(u16::from_le_bytes(self.data_length));
        if length == 0 || length > INTERNAL_EMIT_PAYLOAD_CAPACITY {
            return Err(EmitRejection::InvalidPayloadFrame);
        }
        let payload = self
            .data
            .get(..length)
            .ok_or(EmitRejection::InvalidPayloadFrame)?;
        if self
            .data
            .get(length..)
            .is_none_or(|unused| unused.iter().any(|byte| *byte != 0))
        {
            return Err(EmitRejection::InvalidPayloadFrame);
        }
        Ok(payload)
    }
}

/// Decoded metadata from an internal Event Header frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EmitHeader {
    event_id: EventId,
    cardinality: EventCardinality,
    message_size: usize,
}

impl EmitHeader {
    /// Event ID used by the Workflow matcher.
    #[must_use]
    pub fn event_id(&self) -> &EventId {
        &self.event_id
    }

    /// Inner Event input cardinality.
    #[must_use]
    pub const fn cardinality(&self) -> EventCardinality {
        self.cardinality
    }

    /// Fixed wire size of one inner Event message.
    #[must_use]
    pub const fn message_size(&self) -> usize {
        self.message_size
    }
}

/// Receiver-side view of one accepted `internal.emit` request.
///
/// WorkflowRuntime can inspect [`header`](Self::header) to match the Event ID,
/// then use [`forward_to`](Self::forward_to) to copy each opaque Event message
/// directly into a multicast request lane. Business payload bytes are never
/// decoded or collected in an intermediate buffer.
#[must_use = "an accepted Event request must be forwarded or discarded"]
pub struct InternalEmitRequest {
    header: EmitHeader,
    frames: RpcStream<RpcFrame<InternalEmitFrame>>,
}

impl InternalEmitRequest {
    /// Reads and validates the first `internal.emit` Header frame.
    ///
    /// Protocol rejection is returned as the Method's typed error; malformed
    /// RPC framing remains an outer transport error.
    pub async fn accept(
        mut frames: RpcStream<RpcFrame<InternalEmitFrame>>,
    ) -> RpcResult<Result<Self, EmitErrorFrame>> {
        let Some(frame) = frames.next().await else {
            return Ok(Err(EmitErrorFrame::new(EmitRejection::InvalidHeader)));
        };
        let frame = frame?;
        let header = match frame.view()?.header() {
            Ok(header) => header,
            Err(rejection) => return Ok(Err(EmitErrorFrame::new(rejection))),
        };
        Ok(Ok(Self { header, frames }))
    }

    /// Returns metadata used for Workflow rule matching and ingress selection.
    #[must_use]
    pub const fn header(&self) -> &EmitHeader {
        &self.header
    }

    /// Forwards opaque Event messages into a prepared unicast or multicast
    /// request writer, then closes its request direction.
    ///
    /// Every destination reads the same shared request frame. This method only
    /// copies bytes from the outer `internal.emit` envelope into that shared
    /// frame once; it does not decode the Event's business payload.
    pub async fn forward_to(
        mut self,
        writer: &mut RpcPayloadWriter,
    ) -> RpcResult<Result<(), EmitErrorFrame>> {
        let mut message_count = 0usize;
        while let Some(frame) = self.frames.next().await {
            message_count = message_count
                .checked_add(1)
                .ok_or(RpcError::InvalidFrameState)?;
            let mut output = writer.reserve().await?;
            if output.as_mut().len() != self.header.message_size {
                return Ok(Err(EmitErrorFrame::new(
                    EmitRejection::DownstreamUnavailable,
                )));
            }

            let mut written = 0usize;
            let mut next_frame = Some(frame?);
            while written < self.header.message_size {
                let frame = match next_frame.take() {
                    Some(frame) => frame,
                    None => match self.frames.next().await {
                        Some(frame) => frame?,
                        None => {
                            return Ok(Err(EmitErrorFrame::new(EmitRejection::TruncatedPayload)));
                        }
                    },
                };
                let frame = frame.view()?;
                let payload = match frame.payload() {
                    Ok(payload) => payload,
                    Err(rejection) => return Ok(Err(EmitErrorFrame::new(rejection))),
                };
                let remaining = self
                    .header
                    .message_size
                    .checked_sub(written)
                    .ok_or(RpcError::InvalidFrameState)?;
                if payload.len() > remaining {
                    return Ok(Err(EmitErrorFrame::new(EmitRejection::InvalidPayloadFrame)));
                }
                let end = written
                    .checked_add(payload.len())
                    .ok_or(RpcError::InvalidFrameState)?;
                let destination = output
                    .as_mut()
                    .get_mut(written..end)
                    .ok_or(RpcError::InvalidFrameState)?;
                destination.copy_from_slice(payload);
                written = end;
            }

            if self.header.cardinality == EventCardinality::Unary {
                match self.frames.next().await {
                    Some(Ok(_extra_frame)) => {
                        return Ok(Err(EmitErrorFrame::new(
                            EmitRejection::InvalidUnaryMessageCount,
                        )));
                    }
                    Some(Err(error)) => return Err(error),
                    None => {}
                }
            }
            output.commit(written)?;
        }

        if self.header.cardinality == EventCardinality::Unary && message_count != 1 {
            return Ok(Err(EmitErrorFrame::new(
                EmitRejection::InvalidUnaryMessageCount,
            )));
        }
        writer.close().await?;
        Ok(Ok(()))
    }

    /// Validates and consumes an unmatched Event without decoding its payload.
    pub async fn discard(mut self) -> RpcResult<Result<(), EmitErrorFrame>> {
        let mut message_count = 0usize;
        let mut message_bytes = 0usize;
        while let Some(frame) = self.frames.next().await {
            let frame = frame?;
            let frame = frame.view()?;
            let payload = match frame.payload() {
                Ok(payload) => payload,
                Err(rejection) => return Ok(Err(EmitErrorFrame::new(rejection))),
            };
            message_bytes = message_bytes
                .checked_add(payload.len())
                .ok_or(RpcError::InvalidFrameState)?;
            if message_bytes > self.header.message_size {
                return Ok(Err(EmitErrorFrame::new(EmitRejection::InvalidPayloadFrame)));
            }
            if message_bytes == self.header.message_size {
                message_count = message_count
                    .checked_add(1)
                    .ok_or(RpcError::InvalidFrameState)?;
                message_bytes = 0;
            }
        }
        if message_bytes != 0 {
            return Ok(Err(EmitErrorFrame::new(EmitRejection::TruncatedPayload)));
        }
        if self.header.cardinality == EventCardinality::Unary && message_count != 1 {
            return Ok(Err(EmitErrorFrame::new(
                EmitRejection::InvalidUnaryMessageCount,
            )));
        }
        Ok(Ok(()))
    }
}

/// Receiver-side reason an Event was rejected before ownership transfer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum EmitRejection {
    /// First frame is absent or not a valid Header.
    InvalidHeader,
    /// Header Event ID is invalid.
    InvalidEventId,
    /// Header Event ID exceeds the wire limit.
    EventIdTooLong,
    /// Header cardinality is unknown.
    InvalidCardinality,
    /// Event message wire size is zero or unrepresentable.
    InvalidMessageSize,
    /// Payload frame metadata or padding is invalid.
    InvalidPayloadFrame,
    /// Request EOF occurred partway through a message.
    TruncatedPayload,
    /// Unary Event did not contain exactly one message.
    InvalidUnaryMessageCount,
    /// Matched Workflow inputs are unavailable or incompatible.
    DownstreamUnavailable,
    /// Error code is not recognized by this protocol version.
    Unknown,
}

impl EmitRejection {
    const fn code(self) -> u8 {
        match self {
            Self::InvalidHeader => 1,
            Self::InvalidEventId => 2,
            Self::EventIdTooLong => 3,
            Self::InvalidCardinality => 4,
            Self::InvalidMessageSize => 5,
            Self::InvalidPayloadFrame => 6,
            Self::TruncatedPayload => 7,
            Self::InvalidUnaryMessageCount => 8,
            Self::DownstreamUnavailable => 9,
            Self::Unknown => u8::MAX,
        }
    }

    const fn from_code(code: u8) -> Self {
        match code {
            1 => Self::InvalidHeader,
            2 => Self::InvalidEventId,
            3 => Self::EventIdTooLong,
            4 => Self::InvalidCardinality,
            5 => Self::InvalidMessageSize,
            6 => Self::InvalidPayloadFrame,
            7 => Self::TruncatedPayload,
            8 => Self::InvalidUnaryMessageCount,
            9 => Self::DownstreamUnavailable,
            _ => Self::Unknown,
        }
    }
}

/// Fixed-layout Method error returned by `internal.emit`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Immutable, IntoBytes, KnownLayout, PartialEq, Eq, TryFromBytes)]
pub struct EmitErrorFrame {
    code: u8,
    reserved: [u8; 3],
}

impl EmitErrorFrame {
    /// Encodes one receiver rejection.
    #[must_use]
    pub const fn new(rejection: EmitRejection) -> Self {
        Self {
            code: rejection.code(),
            reserved: [0; 3],
        }
    }

    /// Decodes the rejection reason.
    #[must_use]
    pub fn rejection(&self) -> EmitRejection {
        if self.reserved != [0; 3] {
            return EmitRejection::Unknown;
        }
        EmitRejection::from_code(self.code)
    }
}

/// The unique typed RPC used by all [`EventEmitter`] instances.
pub struct InternalEmit;

impl RpcMethod for InternalEmit {
    const ADDRESS: &'static str = "internal.emit";
    type Request = InternalEmitFrame;
    type Response = ();
    type Error = EmitErrorFrame;
    type Input = Streaming;
    type Output = Unary;
}

/// Failure returned by [`EventEmitter::emit`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EmitError {
    /// The Event type declares an invalid Event ID.
    #[error("invalid Event ID: {0}")]
    InvalidEventId(#[from] EventIdError),
    /// Local Event metadata cannot be represented by the ingress protocol.
    #[error("Event cannot be encoded: {0:?}")]
    Encoding(EmitRejection),
    /// RPC transport or runtime failure.
    #[error(transparent)]
    Rpc(#[from] RpcError),
    /// WorkflowRuntime rejected the Event before ownership transfer.
    #[error("Event was rejected: {0:?}")]
    Rejected(EmitRejection),
}

/// Typed caller façade for the unique `internal.emit` RPC.
#[derive(Clone)]
pub struct EventEmitter {
    rpc: RpcClient,
}

impl EventEmitter {
    /// Wraps an existing client without creating another registry or transport.
    #[must_use]
    pub const fn new(rpc: RpcClient) -> Self {
        Self { rpc }
    }

    /// Emits one typed Event and waits until WorkflowRuntime accepts ownership.
    ///
    /// This does not wait for matching Workflow executions or downstream RPCs
    /// to complete.
    pub async fn emit<E>(
        &self,
        input: <E::Input as EventInputMode<E::Message>>::ClientInput,
    ) -> Result<(), EmitError>
    where
        E: Event,
    {
        let event_id = EventId::try_from(E::ID)?;
        let cardinality = <E::Input as private::InputMode<E::Message>>::cardinality();
        let header = InternalEmitFrame::new_header(&event_id, cardinality, size_of::<E::Message>())
            .map_err(EmitError::Encoding)?;
        let messages = <E::Input as private::InputMode<E::Message>>::into_stream(input);
        let frames = RpcStream::new(EncodedEventStream::new(header, messages));
        let outcome = self.rpc.call::<InternalEmit>(frames)?.await?;
        match outcome {
            Ok(accepted) => {
                accepted.view()?;
                Ok(())
            }
            Err(error) => {
                let rejection = error.view().map_err(EmitError::Rpc)?.rejection();
                Err(EmitError::Rejected(rejection))
            }
        }
    }
}

struct OnceEventStream<T> {
    value: Option<T>,
}

impl<T> Unpin for OnceEventStream<T> {}

impl<T> Stream for OnceEventStream<T> {
    type Item = RpcResult<T>;

    fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.get_mut().value.take().map(Ok))
    }
}

struct EncodedEventStream<T> {
    header: Option<InternalEmitFrame>,
    messages: RpcStream<T>,
    current: Option<T>,
    offset: usize,
}

impl<T> EncodedEventStream<T> {
    fn new(header: InternalEmitFrame, messages: RpcStream<T>) -> Self {
        Self {
            header: Some(header),
            messages,
            current: None,
            offset: 0,
        }
    }
}

impl<T> Unpin for EncodedEventStream<T> {}

impl<T> Stream for EncodedEventStream<T>
where
    T: RpcMessage,
{
    type Item = RpcResult<InternalEmitFrame>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if let Some(header) = this.header.take() {
            return Poll::Ready(Some(Ok(header)));
        }

        loop {
            if let Some(message) = &this.current {
                let bytes = message.as_bytes();
                let remaining = match bytes.get(this.offset..) {
                    Some(remaining) => remaining,
                    None => return Poll::Ready(Some(Err(RpcError::InvalidFrameState))),
                };
                let length = remaining.len().min(INTERNAL_EMIT_PAYLOAD_CAPACITY);
                let Some(chunk) = remaining.get(..length) else {
                    return Poll::Ready(Some(Err(RpcError::InvalidFrameState)));
                };
                let frame = match InternalEmitFrame::new_payload(chunk) {
                    Ok(frame) => frame,
                    Err(_error) => {
                        return Poll::Ready(Some(Err(RpcError::InvalidFrameState)));
                    }
                };
                let Some(next_offset) = this.offset.checked_add(length) else {
                    return Poll::Ready(Some(Err(RpcError::InvalidFrameState)));
                };
                this.offset = next_offset;
                if this.offset == bytes.len() {
                    this.current = None;
                    this.offset = 0;
                }
                return Poll::Ready(Some(Ok(frame)));
            }

            match Pin::new(&mut this.messages).poll_next(context) {
                Poll::Ready(Some(Ok(message))) => this.current = Some(message),
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]
    #![allow(missing_docs)]

    use alloc::boxed::Box;
    use alloc::rc::Rc;
    use alloc::vec::Vec;
    use core::cell::{Cell, RefCell};

    use futures_lite::future::block_on;
    use futures_util::stream;

    use super::*;
    use crate::rpc::{
        RpcAddress, RpcContext, RpcFrame, RpcLaneStorage, RpcMethod, RpcRegistry, RpcStream,
        Streaming, Unary,
    };
    use crate::workflow::Rule;

    struct LargeUnaryEvent;

    impl Event for LargeUnaryEvent {
        const ID: &'static str = "gateway.message.received";
        type Message = [u8; 300];
        type Input = Unary;
    }

    struct SmallStreamingEvent;

    impl Event for SmallStreamingEvent {
        const ID: &'static str = "scheduler.triggered";
        type Message = [u8; 4];
        type Input = Streaming;
    }

    struct InvalidIdEvent;

    impl Event for InvalidIdEvent {
        const ID: &'static str = "invalid.*";
        type Message = [u8; 1];
        type Input = Unary;
    }

    struct WorkflowIngressA;

    impl RpcMethod for WorkflowIngressA {
        const ADDRESS: &'static str = "workflow.alpha";
        type Request = [u8; 300];
        type Response = ();
        type Error = [u8; 1];
        type Input = Unary;
        type Output = Unary;
    }

    struct WorkflowIngressB;

    impl RpcMethod for WorkflowIngressB {
        const ADDRESS: &'static str = "workflow.beta";
        type Request = [u8; 300];
        type Response = ();
        type Error = [u8; 1];
        type Input = Unary;
        type Output = Unary;
    }

    #[test]
    fn unary_event_encodes_header_and_fragmented_payload_before_success() {
        block_on(async {
            let lanes = Box::leak(Box::new(RpcLaneStorage::<1, 256, 1>::new()));
            let registry = RpcRegistry::new(lanes);
            let received = Rc::new(RefCell::new(Vec::new()));
            let handler_received = Rc::clone(&received);
            registry
                .register::<InternalEmit, _>(
                    move |_context, mut frames: RpcStream<RpcFrame<InternalEmitFrame>>| {
                        let received = Rc::clone(&handler_received);
                        async move {
                            while let Some(frame) = frames.next().await {
                                received.borrow_mut().push(*frame?.view()?);
                            }
                            Ok(Ok(()))
                        }
                    },
                )
                .expect("register internal emit");

            let input = [0x5a; 300];
            EventEmitter::new(registry.client())
                .emit::<LargeUnaryEvent>(input)
                .await
                .expect("emit unary event");

            let frames = received.borrow();
            let mut frames = frames.iter();
            let header = frames
                .next()
                .expect("header frame")
                .header()
                .expect("decode header");
            assert_eq!(header.event_id().as_str(), LargeUnaryEvent::ID);
            assert_eq!(header.cardinality(), EventCardinality::Unary);
            assert_eq!(header.message_size(), 300);

            let mut payload = Vec::new();
            for frame in frames {
                payload.extend_from_slice(frame.payload().expect("decode payload"));
            }
            assert_eq!(payload, input);
        });
    }

    #[test]
    fn streaming_event_preserves_message_order_and_allows_empty_stream() {
        block_on(async {
            let lanes = Box::leak(Box::new(RpcLaneStorage::<1, 256, 1>::new()));
            let registry = RpcRegistry::new(lanes);
            let received = Rc::new(RefCell::new(Vec::new()));
            let handler_received = Rc::clone(&received);
            registry
                .register::<InternalEmit, _>(
                    move |_context, mut frames: RpcStream<RpcFrame<InternalEmitFrame>>| {
                        let received = Rc::clone(&handler_received);
                        async move {
                            while let Some(frame) = frames.next().await {
                                received.borrow_mut().push(*frame?.view()?);
                            }
                            Ok(Ok(()))
                        }
                    },
                )
                .expect("register internal emit");
            let emitter = EventEmitter::new(registry.client());

            let input = RpcStream::new(stream::iter([Ok([1, 2, 3, 4]), Ok([5, 6, 7, 8])]));
            emitter
                .emit::<SmallStreamingEvent>(input)
                .await
                .expect("emit streaming event");

            {
                let frames = received.borrow();
                let mut frames = frames.iter();
                let header = frames
                    .next()
                    .expect("streaming header")
                    .header()
                    .expect("decode streaming header");
                assert_eq!(header.cardinality(), EventCardinality::Streaming);
                assert_eq!(
                    frames
                        .next()
                        .expect("first payload frame")
                        .payload()
                        .expect("first payload"),
                    &[1, 2, 3, 4]
                );
                assert_eq!(
                    frames
                        .next()
                        .expect("second payload frame")
                        .payload()
                        .expect("second payload"),
                    &[5, 6, 7, 8]
                );
                assert!(frames.next().is_none());
            }

            received.borrow_mut().clear();
            emitter
                .emit::<SmallStreamingEvent>(RpcStream::new(stream::empty()))
                .await
                .expect("emit empty stream");
            let frames = received.borrow();
            let mut frames = frames.iter();
            assert!(frames.next().is_some_and(|frame| frame.header().is_ok()));
            assert!(frames.next().is_none());
        });
    }

    #[test]
    fn invalid_event_id_is_rejected_before_rpc_io() {
        let lanes = Box::leak(Box::new(RpcLaneStorage::<1, 256, 1>::new()));
        let registry = RpcRegistry::new(lanes);
        let called = Rc::new(Cell::new(false));
        let handler_called = Rc::clone(&called);
        registry
            .register::<InternalEmit, _>(
                move |_context, _frames: RpcStream<RpcFrame<InternalEmitFrame>>| {
                    handler_called.set(true);
                    async { Ok(Ok(())) }
                },
            )
            .expect("register internal emit");

        let result = block_on(EventEmitter::new(registry.client()).emit::<InvalidIdEvent>([1]));
        assert!(matches!(result, Err(EmitError::InvalidEventId(_))));
        assert!(!called.get());
    }

    #[test]
    fn receiver_rejection_is_restored_as_emit_error() {
        block_on(async {
            let lanes = Box::leak(Box::new(RpcLaneStorage::<1, 256, 1>::new()));
            let registry = RpcRegistry::new(lanes);
            registry
                .register::<InternalEmit, _>(
                    |_context, _frames: RpcStream<RpcFrame<InternalEmitFrame>>| async {
                        Ok(Err(EmitErrorFrame::new(EmitRejection::InvalidPayloadFrame)))
                    },
                )
                .expect("register rejecting internal emit");

            let error = EventEmitter::new(registry.client())
                .emit::<LargeUnaryEvent>([0; 300])
                .await
                .expect_err("receiver rejection");
            assert!(matches!(
                error,
                EmitError::Rejected(EmitRejection::InvalidPayloadFrame)
            ));
        });
    }

    #[test]
    fn internal_emit_matches_event_id_then_multicasts_opaque_message_once() {
        block_on(async {
            let lanes = Box::leak(Box::new(RpcLaneStorage::<3, 300, 3>::new()));
            let registry = RpcRegistry::new(lanes);
            let observations = Rc::new(RefCell::new(Vec::new()));

            for address in [WorkflowIngressA::ADDRESS, WorkflowIngressB::ADDRESS] {
                let observations = Rc::clone(&observations);
                let handler = move |_context, frame: RpcFrame<[u8; 300]>| {
                    let observations = Rc::clone(&observations);
                    async move {
                        let message = frame.view()?;
                        observations
                            .borrow_mut()
                            .push((message.as_ptr() as usize, *message));
                        Ok(Ok(()))
                    }
                };
                if address == WorkflowIngressA::ADDRESS {
                    registry
                        .register::<WorkflowIngressA, _>(handler)
                        .expect("register workflow alpha");
                } else {
                    registry
                        .register::<WorkflowIngressB, _>(handler)
                        .expect("register workflow beta");
                }
            }

            let routes = Rc::new([
                (
                    Rule::try_from("gateway.*").expect("valid alpha rule"),
                    RpcAddress::try_from(WorkflowIngressA::ADDRESS).expect("valid alpha address"),
                ),
                (
                    Rule::try_from("gateway.message.received").expect("valid beta rule"),
                    RpcAddress::try_from(WorkflowIngressB::ADDRESS).expect("valid beta address"),
                ),
            ]);
            registry
                .register::<InternalEmit, _>(move |context: RpcContext, frames| {
                    let routes = Rc::clone(&routes);
                    async move {
                        let request = match InternalEmitRequest::accept(frames).await? {
                            Ok(request) => request,
                            Err(rejection) => return Ok(Err(rejection)),
                        };
                        let addresses: Vec<_> = routes
                            .iter()
                            .filter(|(rule, _address)| rule.matches(request.header().event_id()))
                            .map(|(_rule, address)| address.clone())
                            .collect();
                        let (mut writer, branches) =
                            context.client().multicast_payload(&addresses)?;
                        let outcome = request.forward_to(&mut writer).await?;
                        drop(branches);
                        Ok(outcome)
                    }
                })
                .expect("register internal emit");

            let input = [0x3c; 300];
            EventEmitter::new(registry.client())
                .emit::<LargeUnaryEvent>(input)
                .await
                .expect("emit matched event");

            let observations = observations.borrow();
            let mut observations = observations.iter();
            let first = observations.next().expect("first workflow observation");
            let second = observations.next().expect("second workflow observation");
            assert!(observations.next().is_none());
            assert_eq!(first.1, input);
            assert_eq!(second.1, input);
            assert_eq!(first.0, second.0);
        });
    }
}
