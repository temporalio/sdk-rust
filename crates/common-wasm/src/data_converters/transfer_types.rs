use super::{
    PayloadConversionError, PayloadConverter, SerializationContext, TemporalDeserializable,
    TemporalSerializable,
};
use crate::protos::temporal::api::common::v1::Payload;
use std::error::Error;

/// Associates a model with its transfer type. Use `#[derive(temporalio_macros::TemporalTransfer)]`
/// to implement this trait.
pub trait HasTransferType:
    Sized + TemporalSerializable + TemporalDeserializable + TryFrom<Self::Transfer>
{
    /// The representation passed to the configured data converter.
    type Transfer: TemporalSerializable
        + TemporalDeserializable
        + for<'a> TryFrom<&'a Self>
        + 'static;
}

/// A transfer type whose concrete type is hidden. Useful as the return type for
/// [`TemporalSerializable::to_transfer_value`].
pub struct TransferValue(Box<dyn ErasedTransferValue>);

impl TransferValue {
    /// Serializes the transfer value using the context's payload converter.
    pub fn to_payload(
        &self,
        converter: &PayloadConverter,
        context: &SerializationContext<'_>,
    ) -> Result<Payload, PayloadConversionError> {
        self.0.to_payload(converter, context)
    }

    /// Preserves the transfer representation's multiple-payload behavior.
    pub fn to_payloads(
        &self,
        converter: &PayloadConverter,
        context: &SerializationContext<'_>,
    ) -> Result<Vec<Payload>, PayloadConversionError> {
        self.0.to_payloads(converter, context)
    }
}

trait ErasedTransferValue {
    fn to_payload(
        &self,
        converter: &PayloadConverter,
        context: &SerializationContext<'_>,
    ) -> Result<Payload, PayloadConversionError>;
    fn to_payloads(
        &self,
        converter: &PayloadConverter,
        context: &SerializationContext<'_>,
    ) -> Result<Vec<Payload>, PayloadConversionError>;
}

impl<T: TemporalSerializable + 'static> ErasedTransferValue for T {
    fn to_payload(
        &self,
        converter: &PayloadConverter,
        context: &SerializationContext<'_>,
    ) -> Result<Payload, PayloadConversionError> {
        converter.to_payload_without_transfer(context, self)
    }

    fn to_payloads(
        &self,
        converter: &PayloadConverter,
        context: &SerializationContext<'_>,
    ) -> Result<Vec<Payload>, PayloadConversionError> {
        converter.to_payloads_without_transfer(context, self)
    }
}

/// Converts a borrowed model without requiring the model to be cloned.
pub fn to_transfer_value<'a, T>(value: &'a T) -> Result<TransferValue, PayloadConversionError>
where
    T: HasTransferType,
    <T::Transfer as TryFrom<&'a T>>::Error: Error + Send + Sync + 'static,
{
    let transfer = T::Transfer::try_from(value)
        .map_err(|error| PayloadConversionError::EncodingError(Box::new(error)))?;
    Ok(TransferValue(Box::new(transfer)))
}

/// The result of [`TemporalDeserializable::transfer_decoder`]. Decodes a payload(s) into
/// a model type by deserializing into the model's transfer type first, then converting
/// that transfer value into a model value.
pub struct TransferDecoder<T> {
    decode: fn(
        &PayloadConverter,
        &SerializationContext<'_>,
        Payload,
    ) -> Result<T, PayloadConversionError>,
    decode_payloads: fn(
        &PayloadConverter,
        &SerializationContext<'_>,
        Vec<Payload>,
    ) -> Result<T, PayloadConversionError>,
}

impl<T> TransferDecoder<T> {
    /// Returns a transfer decoder for a transfer-convertible type `T`.
    pub fn for_model() -> Self
    where
        T: HasTransferType,
        <T as TryFrom<T::Transfer>>::Error: Error + Send + Sync + 'static,
    {
        Self {
            decode: |converter, context, payload| {
                let transfer: T::Transfer =
                    converter.from_payload_without_transfer(context, payload)?;
                T::try_from(transfer)
                    .map_err(|error| PayloadConversionError::EncodingError(Box::new(error)))
            },
            decode_payloads: |converter, context, payloads| {
                let transfer: T::Transfer =
                    converter.from_payloads_without_transfer(context, payloads)?;
                T::try_from(transfer)
                    .map_err(|error| PayloadConversionError::EncodingError(Box::new(error)))
            },
        }
    }

    /// Deserializes a transfer-convertible type `T` by deserializing into `T`'s transfer
    /// type and converting the result into `T`.
    pub fn decode(
        &self,
        converter: &PayloadConverter,
        context: &SerializationContext<'_>,
        payload: Payload,
    ) -> Result<T, PayloadConversionError> {
        (self.decode)(converter, context, payload)
    }

    /// Deserializes a transfer-convertible type `T` by deserializing into `T`'s transfer
    /// type and converting the result into `T`.
    pub fn decode_payloads(
        &self,
        converter: &PayloadConverter,
        context: &SerializationContext<'_>,
        payloads: Vec<Payload>,
    ) -> Result<T, PayloadConversionError> {
        (self.decode_payloads)(converter, context, payloads)
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        data_converters::{
            __private, DataConverter, GenericPayloadConverter, HasTransferType, MultiArgs2,
            NoopDecodeHint, PayloadConversionError, PayloadConverter, ProstSerializable, RawValue,
            SerializationContext, SerializationContextData, TemporalDeserializable,
            TemporalSerializable, WorkflowSerializationContext,
        },
        error::{ApplicationFailure, IncomingError, OutgoingError, OutgoingWorkflowError},
        protos::temporal::api::{
            common::v1::{Payload, WorkflowExecution},
            failure::v1::failure::FailureInfo,
        },
    };
    use std::error::Error;
    use temporalio_macros::TemporalTransfer;

    /// A struct with a String as its transfer type.
    #[derive(Debug, PartialEq, TemporalTransfer)]
    #[temporal(transfer_type = String, crate = crate)]
    struct Id(u64);

    impl From<&Id> for String {
        fn from(value: &Id) -> Self {
            value.0.to_string()
        }
    }

    impl TryFrom<String> for Id {
        type Error = std::num::ParseIntError;

        fn try_from(value: String) -> Result<Self, Self::Error> {
            value.parse().map(Self)
        }
    }

    /// A struct with a protobuf message as its transfer type.
    #[derive(Debug, PartialEq, TemporalTransfer)]
    #[temporal(transfer_type = ProstSerializable<WorkflowExecution>, crate = crate)]
    struct ProtoModel(String);

    impl From<&ProtoModel> for ProstSerializable<WorkflowExecution> {
        fn from(value: &ProtoModel) -> Self {
            Self(WorkflowExecution {
                workflow_id: value.0.clone(),
                run_id: "transfer".to_owned(),
            })
        }
    }

    impl From<ProstSerializable<WorkflowExecution>> for ProtoModel {
        fn from(value: ProstSerializable<WorkflowExecution>) -> Self {
            Self(value.0.workflow_id)
        }
    }

    /// A struct with a String transfer type and a custom TemporalSerializable implementation,
    /// so tests can tell whether transfer conversion was applied.
    #[derive(Debug, PartialEq)]
    struct NativeModel(u64);

    impl HasTransferType for NativeModel {
        type Transfer = String;
    }

    impl From<&NativeModel> for String {
        fn from(value: &NativeModel) -> Self {
            format!("wire-{}", value.0)
        }
    }

    impl TryFrom<String> for NativeModel {
        type Error = std::num::ParseIntError;

        fn try_from(value: String) -> Result<Self, Self::Error> {
            value.strip_prefix("wire-").unwrap_or("").parse().map(Self)
        }
    }

    impl TemporalSerializable for NativeModel {
        fn to_transfer_value(
            &self,
        ) -> Result<Option<__private::TransferValue>, PayloadConversionError> {
            __private::to_transfer_value(self).map(Some)
        }

        fn to_payload(
            &self,
            context: &SerializationContext<'_>,
        ) -> Result<Payload, PayloadConversionError> {
            context.converter.to_payload(context, &self.0)
        }
    }

    impl TemporalDeserializable for NativeModel {
        fn transfer_decoder() -> Option<__private::TransferDecoder<Self>> {
            Some(__private::TransferDecoder::for_model())
        }

        fn from_payload(
            context: &SerializationContext<'_>,
            payload: Payload,
        ) -> Result<Self, PayloadConversionError> {
            context.converter.from_payload(context, payload).map(Self)
        }
    }

    /// A struct whose transfer type is itself transfer-convertible! Useful so tests can check
    /// that transfer conversion doesn't recursively run on the transfer type.
    #[derive(Debug, PartialEq, TemporalTransfer)]
    #[temporal(transfer_type = NativeModel, crate = crate)]
    struct Outer(u64);

    impl From<&Outer> for NativeModel {
        fn from(value: &Outer) -> Self {
            Self(value.0)
        }
    }

    impl From<NativeModel> for Outer {
        fn from(value: NativeModel) -> Self {
            Self(value.0)
        }
    }

    /// A struct whose conversions always fail, so tests can check
    /// how conversion errors are reported.
    #[derive(TemporalTransfer)]
    #[temporal(transfer_type = String, crate = crate)]
    struct Failing;

    impl TryFrom<&Failing> for String {
        type Error = PayloadConversionError;

        fn try_from(_: &Failing) -> Result<Self, Self::Error> {
            Err(PayloadConversionError::WrongEncoding)
        }
    }

    impl TryFrom<String> for Failing {
        type Error = PayloadConversionError;

        fn try_from(_: String) -> Result<Self, Self::Error> {
            Err(PayloadConversionError::WrongEncoding)
        }
    }

    /// A struct with the empty tuple as its transfer type, so tests can check that the model
    /// keeps `()`'s native encoding, which produces no payloads when encoded as a payload list.
    #[derive(Debug, PartialEq, TemporalTransfer)]
    #[temporal(transfer_type = (), crate = crate)]
    struct Empty;

    impl From<&Empty> for () {
        fn from(_: &Empty) -> Self {}
    }

    impl From<()> for Empty {
        fn from(_: ()) -> Self {
            Self
        }
    }

    #[test]
    fn transfer_values_use_configured_serializer() {
        for converter in [PayloadConverter::default(), PayloadConverter::serde_json()] {
            let context = SerializationContext::new(&SerializationContextData::None, &converter);
            let payload = converter.to_payload(&context, &Id(42)).unwrap();
            assert_eq!(payload.metadata["encoding"], b"json/plain");
            // Confirm that we serialized to the transfer type, a string
            assert_eq!(payload.data, br#""42""#);
            assert_eq!(
                converter.from_payload::<Id>(&context, payload).unwrap(),
                Id(42)
            );
            let payloads = converter.to_payloads(&context, &Id(43)).unwrap();
            assert_eq!(payloads.len(), 1);
            assert_eq!(
                converter.from_payloads::<Id>(&context, payloads).unwrap(),
                Id(43)
            );
            assert!(converter.from_payloads::<Id>(&context, vec![]).is_err());
            let payload = converter.to_payload(&context, &"44").unwrap();
            assert!(
                converter
                    .from_payloads::<Id>(&context, vec![payload.clone(), payload])
                    .is_err()
            );
        }
    }

    /// Tests that the implementation encodes a transfer value with the transfer type's own
    /// encoding, even when that encoding doesn't use serde, as with protobuf. An implementation
    /// that serialized every transfer value with serde would fail here.
    #[test]
    fn transfer_to_protobuf_retains_native_dispatch() {
        let converter = PayloadConverter::UseWrappers;
        let context = SerializationContext::new(&SerializationContextData::None, &converter);
        let payload = converter
            .to_payload(&context, &ProtoModel("id".to_owned()))
            .unwrap();
        assert_eq!(payload.metadata["encoding"], b"binary/protobuf");
        assert_eq!(
            converter
                .from_payload::<ProtoModel>(&context, payload)
                .unwrap(),
            ProtoModel("id".to_owned()),
        );
    }

    // Tests that the implementation converts a value to its transfer type only once. An
    // implementation that kept converting would encode Outer(7) as "wire-7"
    // instead of NativeModel's native encoding, 7.
    #[test]
    fn transfer_step_does_not_chain_through_intermediate_model() {
        let converter = PayloadConverter::default();
        let context = SerializationContext::new(&SerializationContextData::None, &converter);
        let direct = converter.to_payload(&context, &NativeModel(7)).unwrap();
        assert_eq!(direct.data, br#""wire-7""#);
        let payload = converter.to_payload(&context, &Outer(7)).unwrap();
        assert_eq!(payload.data, b"7");
        assert_eq!(
            converter.from_payload::<Outer>(&context, payload).unwrap(),
            Outer(7)
        );
        let payloads = converter.to_payloads(&context, &Outer(8)).unwrap();
        assert_eq!(payloads[0].data, b"8");
        assert_eq!(
            converter
                .from_payloads::<Outer>(&context, payloads)
                .unwrap(),
            Outer(8)
        );
    }

    /// Tests that the implementation reports a failed conversion as an EncodingError
    /// that keeps the original error as its source.
    #[test]
    fn transfer_conversion_errors_are_reported_as_encoding_errors() {
        let converter = PayloadConverter::default();
        let context = SerializationContext::new(&SerializationContextData::None, &converter);
        let error = converter.to_payload(&context, &Failing).unwrap_err();
        assert!(matches!(error, PayloadConversionError::EncodingError(_)));
        assert!(error.source().unwrap().is::<PayloadConversionError>());
        let error = converter.to_payloads(&context, &Failing).unwrap_err();
        assert!(matches!(error, PayloadConversionError::EncodingError(_)));
        let payload = converter.to_payload(&context, &"wire").unwrap();
        let Err(error) = converter.from_payload::<Failing>(&context, payload.clone()) else {
            panic!("transfer decoding must fail");
        };
        assert!(matches!(error, PayloadConversionError::EncodingError(_)));
        let Err(error) = converter.from_payloads::<Failing>(&context, vec![payload]) else {
            panic!("transfer decoding must fail");
        };
        assert!(matches!(error, PayloadConversionError::EncodingError(_)));
    }

    /// Tests that the implementation converts each argument of a multi-argument workflow or
    /// activity separately, with that argument's own transfer type and encoding. This is
    /// kind of an exception to transfer types' "don't transfer-encode nested fields" rule.
    #[test]
    fn transfer_multi_args_convert_each_argument() {
        let converter = PayloadConverter::default();
        let context = SerializationContext::new(&SerializationContextData::None, &converter);
        let values = MultiArgs2(Id(1), ProtoModel("two".to_owned()));
        let payloads = converter.to_payloads(&context, &values).unwrap();
        assert_eq!(payloads.len(), 2);
        assert_eq!(payloads[0].data, br#""1""#);
        assert_eq!(payloads[1].metadata["encoding"], b"binary/protobuf");
        assert_eq!(
            converter
                .from_payloads::<MultiArgs2<Id, ProtoModel>>(&context, payloads)
                .unwrap(),
            values,
        );
    }

    /// Tests that the implementation keeps the transfer type's encoding when encoding a *list* of
    /// payloads, not just a single payload. `()` encodes to an empty list, so [Empty] must too.
    #[test]
    fn transfer_preserves_native_empty_payload_sequence() {
        let converter = PayloadConverter::default();
        let context = SerializationContext::new(&SerializationContextData::None, &converter);
        assert_eq!(
            converter.to_payload(&context, &Empty).unwrap().metadata["encoding"],
            b"binary/null"
        );
        let payloads = converter.to_payloads(&context, &Empty).unwrap();
        assert!(payloads.is_empty());
        assert_eq!(
            converter
                .from_payloads::<Empty>(&context, payloads)
                .unwrap(),
            Empty
        );
    }

    /// Tests that RawValues respect transfer conversion and store the transfer type's
    /// encoded form.
    #[test]
    fn transfer_values_round_trip_through_raw_value() {
        let converter = PayloadConverter::default();
        let raw = RawValue::from_value(&Id(11), &converter);
        assert_eq!(raw.payloads[0].data, br#""11""#);
        assert_eq!(raw.to_value::<Id>(&converter), Id(11));
    }

    /// Tests that application failure details use transfer converters.
    #[test]
    fn transfer_values_round_trip_through_failure_details() {
        let converter = DataConverter::default();
        let context = SerializationContextData::Workflow(WorkflowSerializationContext::new());
        let error = ApplicationFailure::builder(anyhow::anyhow!("failed"))
            .details(ProtoModel("detail".to_owned())) // transfer-convertible type as failure details
            .build();
        let failure = converter.to_failure(
            &context,
            OutgoingError::Workflow(OutgoingWorkflowError::Application(Box::new(error))),
        );
        let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
            panic!("expected application failure");
        };
        assert_eq!(
            info.details.as_ref().unwrap().payloads[0].metadata["encoding"],
            b"binary/protobuf"
        );
        let IncomingError::Application(error) = converter
            .to_error(&context, failure, NoopDecodeHint)
            .unwrap()
        else {
            panic!("expected application error");
        };
        assert_eq!(
            error.details::<ProtoModel>().unwrap(),
            Some(ProtoModel("detail".to_owned()))
        );
    }
}
