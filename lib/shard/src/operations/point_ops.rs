use std::collections::{HashMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::hash::{Hash, Hasher};
use std::mem;

use common::validation::validate_multi_vector;
use itertools::Itertools as _;
use ordered_float::OrderedFloat;
use schemars::JsonSchema;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::common::utils::unordered_hash_unique;
use segment::data_types::named_vectors::NamedVectors;
use segment::data_types::segment_record::{SegmentRecord, SegmentRecordRaw};
use segment::data_types::vectors::{
    BatchVectorStructInternal, DEFAULT_VECTOR_NAME, DenseVector, MultiDenseVector,
    MultiDenseVectorInternal, VectorElementType, VectorInternal, VectorRef, VectorStructInternal,
};
use segment::types::{Filter, Payload, PointIdType, RawPayload, VectorNameBuf};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use sparse::common::types::{DimId, DimWeight};
use strum::{EnumDiscriminants, EnumIter};
use validator::{Validate, ValidationErrors};

/// Defines the mode of the upsert operation
///
/// * `Upsert` - default mode, insert new points, update existing points
/// * `InsertOnly` - only insert new points, do not update existing points
/// * `UpdateOnly` - only update existing points, do not insert new points
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize, Hash)]
#[serde(rename_all = "snake_case")]
pub enum UpdateMode {
    // Default mode - insert new points, update existing points
    #[default]
    Upsert,
    // Only insert new points, do not update existing points
    InsertOnly,
    // Only update existing points, do not insert new points
    UpdateOnly,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, JsonSchema, Validate, Hash)]
#[serde(rename_all = "snake_case")]
pub struct PointIdsList {
    pub points: Vec<PointIdType>,
    #[cfg(feature = "api")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard_key: Option<api::rest::ShardKeySelector>,
}

impl From<Vec<PointIdType>> for PointIdsList {
    fn from(points: Vec<PointIdType>) -> Self {
        Self {
            points,
            #[cfg(feature = "api")]
            shard_key: None,
        }
    }
}

// General idea of having an extra layer of data structures after REST and gRPC
// is to ensure that all vectors are inferenced and validated before they are persisted.
//
// This separation allows to have a single point, enforced by the type system,
// where all Documents and other inference-able objects are resolved into raw vectors.
//
// Separation between VectorStructPersisted and VectorStructInternal is only needed
// for legacy reasons, as the previous implementations wrote VectorStruct to WAL,
// so we need an ability to read it back. VectorStructPersisted reproduces the same
// structure as VectorStruct had in the previous versions.
//
//
//        gRPC              REST API           ┌───┐              WAL
//          │                  │               │ I │               ▲
//          │                  │               │ n │               │
//          │                  │               │ f │               │
//  ┌───────▼───────┐    ┌─────▼──────┐        │ e │     ┌─────────┴───────────┐
//  │ grpc::Vectors ├───►│VectorStruct├───────►│ r ├────►│VectorStructPersisted├─────┐
//  └───────────────┘    └────────────┘        │ e │     └─────────────────────┘     │
//                        Vectors              │ n │      Only Vectors               │
//                        + Documents          │ c │                                 │
//                        + Images             │ e │                                 │
//                        + Other inference    └───┘                                 │
//                        Implement JsonSchema                                       │
//                                                       ┌─────────────────────┐     │
//                                                       │                     ◄─────┘
//                                                       │   Storage           │
//                                                       │                     │
//                        REST API Response              └────────┬────────────┘
//                             ▲                                  │
//                             │                                  │
//                      ┌──────┴──────────────┐         ┌─────────▼───────────┐
//                      │ VectorStructOutput  ◄───┬─────┤VectorStructInternal │
//                      └─────────────────────┘   │     └─────────────────────┘
//                       Only Vectors             │      Only Vectors
//                       Implement JsonSchema     │      Optimized for search
//                                                │
//                                                │
//                      ┌─────────────────────┐   │
//                      │ grpc::VectorsOutput ◄───┘
//                      └───────────┬─────────┘
//                                  │
//                                  ▼
//                              gPRC Response

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, EnumDiscriminants, Hash)]
#[strum_discriminants(derive(EnumIter))]
#[serde(rename_all = "snake_case")]
pub enum PointOperations {
    /// Insert or update points
    UpsertPoints(PointInsertOperationsInternal),
    /// Insert points, or update existing points if condition matches
    UpsertPointsConditional(ConditionalInsertOperationInternal),
    /// Delete point if exists
    DeletePoints { ids: Vec<PointIdType> },
    /// Delete points by given filter criteria
    DeletePointsByFilter(Filter),
    /// Points Sync
    SyncPoints(PointSyncOperation),
    /// Insert or update points with storage-native (raw bytes) vectors
    UpsertPointsRaw(Vec<PointStructRawPersisted>),
    /// Points sync with storage-native (raw bytes) vectors
    SyncPointsRaw(PointSyncRawOperation),
}

impl PointOperations {
    pub fn point_ids(&self) -> Option<Vec<PointIdType>> {
        match self {
            Self::UpsertPoints(op) => Some(op.point_ids()),
            Self::UpsertPointsConditional(op) => Some(op.points_op.point_ids()),
            Self::DeletePoints { ids } => Some(ids.clone()),
            Self::DeletePointsByFilter(_) => None,
            Self::SyncPoints(op) => Some(op.points.iter().map(|point| point.id).collect()),
            Self::UpsertPointsRaw(points) => Some(points.iter().map(|point| point.id).collect()),
            Self::SyncPointsRaw(op) => Some(op.points.iter().map(|point| point.id).collect()),
        }
    }

    pub fn retain_point_ids<F>(&mut self, filter: F)
    where
        F: Fn(&PointIdType) -> bool,
    {
        match self {
            Self::UpsertPoints(op) => op.retain_point_ids(filter),
            Self::UpsertPointsConditional(op) => {
                op.points_op.retain_point_ids(filter);
            }
            Self::DeletePoints { ids } => ids.retain(filter),
            Self::DeletePointsByFilter(_) => (),
            Self::SyncPoints(op) => op.points.retain(|point| filter(&point.id)),
            Self::UpsertPointsRaw(points) => points.retain(|point| filter(&point.id)),
            Self::SyncPointsRaw(op) => op.points.retain(|point| filter(&point.id)),
        }
    }

    /// Drop named-vector references to names not in `valid`. See
    /// [`CollectionUpdateOperations::retain_vector_names`].
    pub fn retain_vector_names(&mut self, valid: &HashSet<VectorNameBuf>) {
        match self {
            Self::UpsertPoints(op) => op.retain_vector_names(valid),
            Self::UpsertPointsConditional(op) => op.points_op.retain_vector_names(valid),
            Self::SyncPoints(op) => {
                for point in &mut op.points {
                    point.vector.retain_vector_names(valid);
                }
            }
            Self::UpsertPointsRaw(points) => {
                for point in points {
                    point.vectors.retain(|(name, _)| valid.contains(name));
                }
            }
            Self::SyncPointsRaw(op) => {
                for point in &mut op.points {
                    point.vectors.retain(|(name, _)| valid.contains(name));
                }
            }
            Self::DeletePoints { .. } | Self::DeletePointsByFilter(_) => (),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, EnumDiscriminants, Hash)]
#[strum_discriminants(derive(EnumIter))]
#[serde(rename_all = "snake_case")]
pub enum PointInsertOperationsInternal {
    /// Inset points from a batch.
    #[serde(rename = "batch")]
    PointsBatch(BatchPersisted),
    /// Insert points from a list
    #[serde(rename = "points")]
    PointsList(Vec<PointStructPersisted>),
}

impl PointInsertOperationsInternal {
    pub fn point_ids(&self) -> Vec<PointIdType> {
        match self {
            Self::PointsBatch(batch) => batch.ids.clone(),
            Self::PointsList(points) => points.iter().map(|point| point.id).collect(),
        }
    }

    pub fn into_point_vec(self) -> Vec<PointStructPersisted> {
        match self {
            PointInsertOperationsInternal::PointsBatch(batch) => {
                let batch_vectors = BatchVectorStructInternal::from(batch.vectors);
                let all_vectors = batch_vectors.into_all_vectors(batch.ids.len());
                let vectors_iter = batch.ids.into_iter().zip(all_vectors);
                match batch.payloads {
                    None => vectors_iter
                        .map(|(id, vectors)| PointStructPersisted {
                            id,
                            vector: VectorStructInternal::from(vectors).into(),
                            payload: None,
                        })
                        .collect(),
                    Some(payloads) => vectors_iter
                        .zip(payloads)
                        .map(|((id, vectors), payload)| PointStructPersisted {
                            id,
                            vector: VectorStructInternal::from(vectors).into(),
                            payload,
                        })
                        .collect(),
                }
            }
            PointInsertOperationsInternal::PointsList(points) => points,
        }
    }

    /// Drop named-vector references to names not in `valid`. See
    /// [`CollectionUpdateOperations::retain_vector_names`].
    pub fn retain_vector_names(&mut self, valid: &HashSet<VectorNameBuf>) {
        match self {
            Self::PointsBatch(batch) => batch.vectors.retain_vector_names(valid),
            Self::PointsList(points) => {
                for point in points {
                    point.vector.retain_vector_names(valid);
                }
            }
        }
    }

    pub fn retain_point_ids<F>(&mut self, mut filter: F)
    where
        F: FnMut(&PointIdType) -> bool,
    {
        self.retain_entries(|_, id| filter(id));
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::PointsBatch(batch) => batch.ids.len(),
            Self::PointsList(points) => points.len(),
        }
    }

    pub(crate) fn point_id_at(&self, index: usize) -> PointIdType {
        match self {
            Self::PointsBatch(batch) => batch.ids[index],
            Self::PointsList(points) => points[index].id,
        }
    }

    pub(crate) fn payload_at(&self, index: usize) -> Option<&Payload> {
        match self {
            Self::PointsBatch(batch) => batch
                .payloads
                .as_ref()
                .and_then(|payloads| payloads.get(index))
                .and_then(Option::as_ref),
            Self::PointsList(points) => points[index].payload.as_ref(),
        }
    }

    pub(crate) fn has_vector_at(&self, index: usize, vector_name: &str) -> bool {
        match self {
            Self::PointsBatch(batch) => match &batch.vectors {
                BatchVectorStructPersisted::Single(vectors) => {
                    vector_name == DEFAULT_VECTOR_NAME && index < vectors.len()
                }
                BatchVectorStructPersisted::MultiDense(vectors) => {
                    vector_name == DEFAULT_VECTOR_NAME && index < vectors.len()
                }
                BatchVectorStructPersisted::Named(vectors) => vectors
                    .get(vector_name)
                    .is_some_and(|vecs| index < vecs.len()),
            },
            Self::PointsList(points) => match &points[index].vector {
                VectorStructPersisted::Single(_) | VectorStructPersisted::MultiDense(_) => {
                    vector_name == DEFAULT_VECTOR_NAME
                }
                VectorStructPersisted::Named(vectors) => vectors.contains_key(vector_name),
            },
        }
    }

    pub(crate) fn retain_by_index<F>(&mut self, mut predicate: F)
    where
        F: FnMut(usize) -> bool,
    {
        self.retain_entries(|index, _| predicate(index));
    }

    fn retain_entries<F>(&mut self, mut predicate: F)
    where
        F: FnMut(usize, &PointIdType) -> bool,
    {
        match self {
            Self::PointsBatch(batch) => {
                let mut retain_indices = HashSet::new();
                retain_with_index(&mut batch.ids, |index, id| {
                    if predicate(index, id) {
                        retain_indices.insert(index);
                        true
                    } else {
                        false
                    }
                });

                match &mut batch.vectors {
                    BatchVectorStructPersisted::Single(vectors) => {
                        retain_with_index(vectors, |index, _| retain_indices.contains(&index));
                    }

                    BatchVectorStructPersisted::MultiDense(vectors) => {
                        retain_with_index(vectors, |index, _| retain_indices.contains(&index));
                    }

                    BatchVectorStructPersisted::Named(vectors) => {
                        for vectors in vectors.values_mut() {
                            retain_with_index(vectors, |index, _| retain_indices.contains(&index));
                        }
                    }
                }

                if let Some(payload) = &mut batch.payloads {
                    retain_with_index(payload, |index, _| retain_indices.contains(&index));
                }
            }
            Self::PointsList(points) => {
                retain_with_index(points, |index, point| predicate(index, &point.id));
            }
        }
    }
}

impl From<BatchPersisted> for PointInsertOperationsInternal {
    fn from(batch: BatchPersisted) -> Self {
        PointInsertOperationsInternal::PointsBatch(batch)
    }
}

impl From<Vec<PointStructPersisted>> for PointInsertOperationsInternal {
    fn from(points: Vec<PointStructPersisted>) -> Self {
        PointInsertOperationsInternal::PointsList(points)
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, Hash)]
pub struct ConditionalInsertOperationInternal {
    pub points_op: PointInsertOperationsInternal,
    /// Condition to check, if the point already exists
    pub condition: Filter,
    /// Mode of the upsert operation. If None, defaults to Upsert behavior.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_mode: Option<UpdateMode>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, Hash)]
pub struct PointSyncOperation {
    /// Minimal id of the sync range
    pub from_id: Option<PointIdType>,
    /// Maximal id og
    pub to_id: Option<PointIdType>,
    pub points: Vec<PointStructPersisted>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, Hash)]
pub struct PointSyncRawOperation {
    /// Minimal id of the sync range
    pub from_id: Option<PointIdType>,
    /// Maximal id of the sync range
    pub to_id: Option<PointIdType>,
    pub points: Vec<PointStructRawPersisted>,
}

pub type RawVectorsPersisted = SmallVec<[(VectorNameBuf, Vec<u8>); 1]>;

/// A point with vectors as storage-native bytes, as it is persisted in WAL.
#[derive(Clone, PartialEq, Deserialize, Serialize, Hash)]
#[serde(rename_all = "snake_case")]
pub struct PointStructRawPersisted {
    /// Point id
    pub id: PointIdType,
    /// All named vectors of the point, storage-native bytes per vector name
    #[serde(with = "raw_vectors_serde")]
    pub vectors: RawVectorsPersisted,
    /// Payload values (optional)
    pub payload: Option<Payload>,
    /// The whole payload as a single encoded blob, as read from storage.
    ///
    /// Mutually exclusive with `payload`. Kept from the sender all the way into the WAL
    /// and parsed once, when the point is applied. Skipped when `None` so WAL entries
    /// without a blob stay byte-identical to those written before this field existed.
    ///
    /// Costs more WAL bytes than `payload` would, since the blob is JSON while a parsed
    /// payload becomes a compact CBOR map. Decoding earlier to win them back would mean a
    /// second full deserialization, so the blob is carried as-is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_raw: Option<RawPayload>,
}

/// Serde helper for [`PointStructRawPersisted::vectors`]: each vector blob in the
/// `(name, bytes)` pair list goes through [`common::raw_bytes_serde`], so it is encoded as
/// a compact byte string instead of the serde default of a sequence of integers.
mod raw_vectors_serde {
    use common::raw_bytes_serde::{ByteVec, BytesRef};
    use segment::types::VectorNameBuf;
    use serde::de::Deserializer;
    use serde::ser::{SerializeSeq, Serializer};

    use super::RawVectorsPersisted;

    pub fn serialize<S: Serializer>(
        vectors: &[(VectorNameBuf, Vec<u8>)],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(vectors.len()))?;
        for (name, bytes) in vectors {
            seq.serialize_element(&(name, BytesRef(bytes)))?;
        }
        seq.end()
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<RawVectorsPersisted, D::Error> {
        let raw: Vec<(VectorNameBuf, ByteVec)> = serde::Deserialize::deserialize(deserializer)?;
        Ok(raw
            .into_iter()
            .map(|(name, bytes)| (name, bytes.0))
            .collect())
    }
}

impl From<SegmentRecordRaw> for PointStructRawPersisted {
    /// A raw read hands out the payload as stored, so the blob travels as-is and
    /// nothing is parsed or encoded here.
    fn from(record: SegmentRecordRaw) -> Self {
        let SegmentRecordRaw {
            id,
            vectors,
            payload,
        } = record;

        Self {
            id,
            vectors: vectors.unwrap_or_default(),
            payload: None,
            payload_raw: payload,
        }
    }
}

impl PointStructRawPersisted {
    /// Move a raw payload blob into the parsed [`Self::payload`], decoding it.
    ///
    /// The blob is taken only once it has parsed, so a failure leaves the point holding it
    /// rather than holding neither representation.
    pub fn decode_payload_raw(&mut self) -> OperationResult<()> {
        let Some(payload_raw) = &self.payload_raw else {
            return Ok(());
        };

        debug_assert!(self.payload.is_none());

        self.payload = Some(payload_raw.decode()?);
        self.payload_raw = None;

        Ok(())
    }

    /// Whether this point carries the data stored in `segment_record`.
    ///
    /// A point reaches here with its payload already parsed — both raw entry points
    /// require it — so the stored blob is decoded to compare. The blob-to-blob arms are
    /// an unreachable fallback, kept correct in case a caller ever compares first.
    pub fn is_equal_to(&self, segment_record: &SegmentRecordRaw) -> bool {
        let SegmentRecordRaw {
            id,
            vectors,
            payload,
        } = segment_record;

        if &self.id != id {
            return false;
        }

        let segment_vectors = vectors.as_deref().unwrap_or(&[]);
        if self.vectors.len() != segment_vectors.len() {
            return false;
        }
        for (name, bytes) in segment_vectors {
            let own_bytes = self
                .vectors
                .iter()
                .find(|(own_name, _)| own_name == name)
                .map(|(_, bytes)| bytes);
            if own_bytes != Some(bytes) {
                return false;
            }
        }

        // Check if payloads are equal, empty and non-existent payloads are considered equal
        match (&self.payload_raw, payload) {
            (Some(own_blob), Some(segment_blob)) => own_blob == segment_blob,
            (Some(own_blob), None) => own_blob.decode().is_ok_and(|payload| payload.is_empty()),
            (None, _) => {
                let self_payload = self.payload.as_ref().filter(|p| !p.is_empty());
                let Ok(segment_payload) = payload.as_ref().map(RawPayload::decode).transpose()
                else {
                    // A blob that cannot be parsed is not the data this point carries
                    return false;
                };
                let segment_payload = segment_payload.filter(|payload| !payload.is_empty());
                self_payload == segment_payload.as_ref()
            }
        }
    }
}

#[cfg(feature = "api")]
impl From<PointStructRawPersisted> for api::grpc::qdrant::PointStructRaw {
    fn from(value: PointStructRawPersisted) -> Self {
        let PointStructRawPersisted {
            id,
            vectors,
            payload,
            payload_raw,
        } = value;

        Self {
            id: Some(id.into()),
            vectors: vectors.into_iter().collect(),
            payload: payload
                .map(api::conversions::json::payload_to_proto)
                .unwrap_or_default(),
            raw_payload: payload_raw.map(api::grpc::qdrant::RawPayload::from),
        }
    }
}

#[cfg(feature = "api")]
impl TryFrom<api::grpc::qdrant::PointStructRaw> for PointStructRawPersisted {
    type Error = tonic::Status;

    fn try_from(value: api::grpc::qdrant::PointStructRaw) -> Result<Self, Self::Error> {
        let api::grpc::qdrant::PointStructRaw {
            id,
            vectors,
            payload,
            raw_payload,
        } = value;

        let id = id
            .ok_or_else(|| tonic::Status::invalid_argument("Empty id is not allowed"))?
            .try_into()?;

        // Only the encoding tag is checked here; the blob itself is parsed when the point
        // is applied. Rejecting both fields mirrors how the request rejects both
        // `points` and `raw_points`.
        let payload_raw = raw_payload.map(RawPayload::try_from).transpose()?;
        if payload_raw.is_some() && !payload.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "Only one of `payload` and `raw_payload` can be set for a point",
            ));
        }

        // An empty payload is normalized to `None`.
        let payload = api::conversions::json::proto_to_payloads(payload)?;
        let payload = (!payload.is_empty()).then_some(payload);

        Ok(Self {
            id,
            vectors: vectors.into_iter().collect(),
            payload,
            payload_raw,
        })
    }
}

impl Debug for PointStructRawPersisted {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let vectors = self
            .vectors
            .iter()
            .map(|(name, bytes)| format!("{name}: {} bytes", bytes.len()))
            .join(", ");
        let payload_raw = self
            .payload_raw
            .as_ref()
            .map(|payload| format!("{} bytes", payload.payload_bytes.len()));
        // Only the number of keys: payload values must not end up in logs
        let payload = self
            .payload
            .as_ref()
            .map(|payload| format!("{} key(s)", payload.len()));
        write!(
            f,
            "PointStructRawPersisted {{ id: {}, vectors: [{vectors}], payload: {payload:?}, payload_raw: {payload_raw:?} }}",
            self.id,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, Hash)]
#[serde(rename_all = "snake_case")]
pub struct BatchPersisted {
    pub ids: Vec<PointIdType>,
    pub vectors: BatchVectorStructPersisted,
    pub payloads: Option<Vec<Option<Payload>>>,
}

#[cfg(feature = "api")]
impl TryFrom<BatchPersisted> for Vec<api::grpc::qdrant::PointStruct> {
    type Error = tonic::Status;

    fn try_from(batch: BatchPersisted) -> Result<Self, Self::Error> {
        let BatchPersisted {
            ids,
            vectors,
            payloads,
        } = batch;
        let mut points = Vec::with_capacity(ids.len());
        let batch_vectors = BatchVectorStructInternal::from(vectors);
        let all_vectors = batch_vectors.into_all_vectors(ids.len());
        for (i, p_id) in ids.into_iter().enumerate() {
            let id = Some(p_id.into());
            let vector = all_vectors.get(i).cloned();
            let payload = payloads.as_ref().and_then(|payloads| {
                payloads.get(i).map(|payload| match payload {
                    None => HashMap::new(),
                    Some(payload) => api::conversions::json::payload_to_proto(payload.clone()),
                })
            });
            let vectors: Option<VectorStructInternal> = vector.map(NamedVectors::into);

            let point = api::grpc::qdrant::PointStruct {
                id,
                vectors: vectors.map(api::grpc::qdrant::Vectors::from),
                payload: payload.unwrap_or_default(),
            };
            points.push(point);
        }

        Ok(points)
    }
}

#[derive(Clone, PartialEq, Deserialize, Serialize)]
#[serde(untagged, rename_all = "snake_case")]
pub enum BatchVectorStructPersisted {
    Single(Vec<DenseVector>),
    MultiDense(Vec<MultiDenseVector>),
    Named(HashMap<VectorNameBuf, Vec<VectorPersisted>>),
}

/// Like [`VectorStructPersisted`], only prints a prefix of the data, so the batch's vectors
/// don't end up in logs in full.
impl Debug for BatchVectorStructPersisted {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        /// How many vectors of the batch, and how many elements of each vector, to print.
        const PREFIX: usize = 4;

        fn dense(vector: &[VectorElementType]) -> String {
            let first_elements = vector.iter().take(PREFIX).join(", ");
            format!("[{first_elements}, ... x {}]", vector.len())
        }

        fn multi_dense(vector: &MultiDenseVector) -> String {
            let first_vectors = vector.iter().take(PREFIX).map(|v| dense(v)).join(", ");
            format!("[{first_vectors}, ... x {}]", vector.len())
        }

        match self {
            BatchVectorStructPersisted::Single(vectors) => {
                let first = vectors.iter().take(PREFIX).map(|v| dense(v)).join(", ");
                write!(f, "Single([{first}, ... x {}])", vectors.len())
            }
            BatchVectorStructPersisted::MultiDense(vectors) => {
                let first = vectors.iter().take(PREFIX).map(multi_dense).join(", ");
                write!(f, "MultiDense([{first}, ... x {}])", vectors.len())
            }
            BatchVectorStructPersisted::Named(vectors) => {
                write!(f, "Named(( ")?;
                for (name, batch) in vectors {
                    let first = batch
                        .iter()
                        .take(PREFIX)
                        .map(|v| format!("{v:?}"))
                        .join(", ");
                    write!(f, "{name}: [{first}, ... x {}], ", batch.len())?;
                }
                write!(f, "))")
            }
        }
    }
}

impl BatchVectorStructPersisted {
    /// Drop named-vector references to names not in `valid`. See
    /// [`CollectionUpdateOperations::retain_vector_names`].
    pub fn retain_vector_names(&mut self, valid: &HashSet<VectorNameBuf>) {
        if let BatchVectorStructPersisted::Named(named) = self {
            named.retain(|name, _| valid.contains(name));
        }
    }
}

impl Hash for BatchVectorStructPersisted {
    fn hash<H: Hasher>(&self, state: &mut H) {
        mem::discriminant(self).hash(state);
        match self {
            BatchVectorStructPersisted::Single(dense) => {
                for vector in dense {
                    for v in vector {
                        OrderedFloat(*v).hash(state);
                    }
                }
            }
            BatchVectorStructPersisted::MultiDense(multidense) => {
                for vector in multidense {
                    for v in vector {
                        for element in v {
                            OrderedFloat(*element).hash(state);
                        }
                    }
                }
            }
            BatchVectorStructPersisted::Named(named) => unordered_hash_unique(state, named.iter()),
        }
    }
}

impl From<BatchVectorStructPersisted> for BatchVectorStructInternal {
    fn from(value: BatchVectorStructPersisted) -> Self {
        match value {
            BatchVectorStructPersisted::Single(vector) => BatchVectorStructInternal::Single(vector),
            BatchVectorStructPersisted::MultiDense(vectors) => {
                BatchVectorStructInternal::MultiDense(
                    vectors
                        .into_iter()
                        .map(MultiDenseVectorInternal::new_unchecked)
                        .collect(),
                )
            }
            BatchVectorStructPersisted::Named(vectors) => BatchVectorStructInternal::Named(
                vectors
                    .into_iter()
                    .map(|(k, v)| (k, v.into_iter().map(VectorInternal::from).collect()))
                    .collect(),
            ),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, Validate, Hash)]
#[serde(rename_all = "snake_case")]
pub struct PointStructPersisted {
    /// Point id
    pub id: PointIdType,
    /// Vectors
    pub vector: VectorStructPersisted,
    /// Payload values (optional)
    pub payload: Option<Payload>,
}

impl PointStructPersisted {
    pub fn get_vectors(&self) -> NamedVectors<'_> {
        let mut named_vectors = NamedVectors::default();
        match &self.vector {
            VectorStructPersisted::Single(vector) => named_vectors.insert(
                DEFAULT_VECTOR_NAME.to_owned(),
                VectorInternal::from(vector.clone()),
            ),
            VectorStructPersisted::MultiDense(vector) => named_vectors.insert(
                DEFAULT_VECTOR_NAME.to_owned(),
                VectorInternal::from(MultiDenseVectorInternal::new_unchecked(vector.clone())),
            ),
            VectorStructPersisted::Named(vectors) => {
                for (name, vector) in vectors {
                    named_vectors.insert(name.clone(), VectorInternal::from(vector.clone()));
                }
            }
        }
        named_vectors
    }

    pub fn is_equal_to(&self, segment_record: &SegmentRecord) -> bool {
        let SegmentRecord {
            id,
            vectors,
            payload,
        } = segment_record;

        if &self.id != id {
            return false;
        }

        let self_vectors = self.get_vectors();

        if let Some(segment_vectors) = vectors {
            if self_vectors.len() != segment_vectors.len() {
                return false;
            }
            for (name, vec) in segment_vectors {
                if self_vectors.get(name) != Some(VectorRef::from(vec)) {
                    return false;
                }
            }
        } else if !self_vectors.is_empty() {
            return false;
        }

        // Check if payloads are equal, empty and non-existent payloads are considered equal
        let self_payload = self.payload.as_ref().filter(|p| !p.is_empty());
        let segment_payload = payload.as_ref().filter(|p| !p.is_empty());
        self_payload == segment_payload
    }
}

#[cfg(feature = "api")]
impl TryFrom<api::rest::schema::Record> for PointStructPersisted {
    type Error = String;

    fn try_from(record: api::rest::schema::Record) -> Result<Self, Self::Error> {
        let api::rest::schema::Record {
            id,
            payload,
            vector,
            shard_key: _,
            order_value: _,
        } = record;

        if vector.is_none() {
            return Err("Vector is empty".to_string());
        }

        Ok(Self {
            id,
            payload,
            vector: VectorStructPersisted::from(vector.unwrap()),
        })
    }
}

#[cfg(feature = "api")]
impl TryFrom<PointStructPersisted> for api::grpc::qdrant::PointStruct {
    type Error = tonic::Status;

    fn try_from(value: PointStructPersisted) -> Result<Self, Self::Error> {
        let PointStructPersisted {
            id,
            vector,
            payload,
        } = value;

        let vectors_internal = VectorStructInternal::try_from(vector).map_err(|e| {
            tonic::Status::invalid_argument(format!("Failed to convert vectors: {e}"))
        })?;

        let vectors = api::grpc::qdrant::Vectors::from(vectors_internal);
        let converted_payload = match payload {
            None => HashMap::new(),
            Some(payload) => api::conversions::json::payload_to_proto(payload),
        };

        Ok(Self {
            id: Some(id.into()),
            vectors: Some(vectors),
            payload: converted_payload,
        })
    }
}

/// Data structure for point vectors, as it is persisted in WAL
#[derive(Clone, PartialEq, Deserialize, Serialize)]
#[serde(untagged, rename_all = "snake_case")]
pub enum VectorStructPersisted {
    Single(DenseVector),
    MultiDense(MultiDenseVector),
    Named(HashMap<VectorNameBuf, VectorPersisted>),
}

impl VectorStructPersisted {
    /// Drop named-vector references to names not in `valid`. See
    /// [`CollectionUpdateOperations::retain_vector_names`].
    pub fn retain_vector_names(&mut self, valid: &HashSet<VectorNameBuf>) {
        if let VectorStructPersisted::Named(named) = self {
            named.retain(|name, _| valid.contains(name));
        }
    }
}

impl std::hash::Hash for VectorStructPersisted {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        mem::discriminant(self).hash(state);
        match self {
            VectorStructPersisted::Single(vec) => {
                for v in vec {
                    OrderedFloat(*v).hash(state);
                }
            }
            VectorStructPersisted::MultiDense(multi_vec) => {
                for vec in multi_vec {
                    for v in vec {
                        OrderedFloat(*v).hash(state);
                    }
                }
            }
            VectorStructPersisted::Named(map) => {
                unordered_hash_unique(state, map.iter());
            }
        }
    }
}

impl Debug for VectorStructPersisted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            VectorStructPersisted::Single(vector) => {
                let first_elements = vector.iter().take(4).join(", ");
                write!(f, "Single([{}, ... x {}])", first_elements, vector.len())
            }
            VectorStructPersisted::MultiDense(vector) => {
                let first_vectors = vector
                    .iter()
                    .take(4)
                    .map(|v| {
                        let first_elements = v.iter().take(4).join(", ");
                        format!("[{}, ... x {}]", first_elements, v.len())
                    })
                    .join(", ");
                write!(f, "MultiDense([{}, ... x {})", first_vectors, vector.len())
            }
            VectorStructPersisted::Named(vectors) => write!(f, "Named(( ")
                .and_then(|_| {
                    for (name, vector) in vectors {
                        write!(f, "{name}: {vector:?}, ")?;
                    }
                    Ok(())
                })
                .and_then(|_| write!(f, "))")),
        }
    }
}

impl VectorStructPersisted {
    /// Check if this vector struct is empty.
    pub fn is_empty(&self) -> bool {
        match self {
            VectorStructPersisted::Single(vector) => vector.is_empty(),
            VectorStructPersisted::MultiDense(vector) => vector.is_empty(),
            VectorStructPersisted::Named(vectors) => vectors.values().all(|v| match v {
                VectorPersisted::Dense(vector) => vector.is_empty(),
                VectorPersisted::Sparse(vector) => vector.indices.is_empty(),
                VectorPersisted::MultiDense(vector) => vector.is_empty(),
            }),
        }
    }
}

impl Validate for VectorStructPersisted {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            VectorStructPersisted::Single(_) => Ok(()),
            VectorStructPersisted::MultiDense(v) => validate_multi_vector(v),
            VectorStructPersisted::Named(v) => common::validation::validate_iter(v.values()),
        }
    }
}

impl From<DenseVector> for VectorStructPersisted {
    fn from(value: DenseVector) -> Self {
        VectorStructPersisted::Single(value)
    }
}

impl From<VectorStructInternal> for VectorStructPersisted {
    fn from(value: VectorStructInternal) -> Self {
        match value {
            VectorStructInternal::Single(vector) => VectorStructPersisted::Single(vector),
            VectorStructInternal::MultiDense(vector) => {
                VectorStructPersisted::MultiDense(vector.into_multi_vectors())
            }
            VectorStructInternal::Named(vectors) => VectorStructPersisted::Named(
                vectors
                    .into_iter()
                    .map(|(k, v)| (k, VectorPersisted::from(v)))
                    .collect(),
            ),
        }
    }
}

#[cfg(feature = "api")]
impl From<api::rest::VectorStructOutput> for VectorStructPersisted {
    fn from(value: api::rest::VectorStructOutput) -> Self {
        match value {
            api::rest::VectorStructOutput::Single(vector) => VectorStructPersisted::Single(vector),
            api::rest::VectorStructOutput::MultiDense(vector) => {
                VectorStructPersisted::MultiDense(vector)
            }
            api::rest::VectorStructOutput::Named(vectors) => VectorStructPersisted::Named(
                vectors
                    .into_iter()
                    .map(|(k, v)| (k, VectorPersisted::from(v)))
                    .collect(),
            ),
        }
    }
}

impl TryFrom<VectorStructPersisted> for VectorStructInternal {
    type Error = OperationError;
    fn try_from(value: VectorStructPersisted) -> Result<Self, Self::Error> {
        let vector_struct = match value {
            VectorStructPersisted::Single(vector) => VectorStructInternal::Single(vector),
            VectorStructPersisted::MultiDense(vector) => {
                VectorStructInternal::MultiDense(MultiDenseVectorInternal::try_from(vector)?)
            }
            VectorStructPersisted::Named(vectors) => VectorStructInternal::Named(
                vectors
                    .into_iter()
                    .map(|(k, v)| (k, VectorInternal::from(v)))
                    .collect(),
            ),
        };
        Ok(vector_struct)
    }
}

impl From<VectorStructPersisted> for NamedVectors<'_> {
    fn from(value: VectorStructPersisted) -> Self {
        match value {
            VectorStructPersisted::Single(vector) => {
                NamedVectors::from_pairs([(DEFAULT_VECTOR_NAME.to_owned(), vector)])
            }
            VectorStructPersisted::MultiDense(vector) => {
                let mut named_vector = NamedVectors::default();
                let multivec = MultiDenseVectorInternal::new_unchecked(vector);

                named_vector.insert(
                    DEFAULT_VECTOR_NAME.to_owned(),
                    segment::data_types::vectors::VectorInternal::from(multivec),
                );
                named_vector
            }
            VectorStructPersisted::Named(vectors) => {
                let mut named_vector = NamedVectors::default();
                for (name, vector) in vectors {
                    named_vector.insert(
                        name,
                        segment::data_types::vectors::VectorInternal::from(vector),
                    );
                }
                named_vector
            }
        }
    }
}

/// Single vector data, as it is persisted in WAL
/// Unlike [`api::rest::Vector`], this struct only stores raw vectors, inferenced or resolved.
/// Unlike [`VectorInternal`], is not optimized for search
#[derive(Clone, PartialEq, Deserialize, Serialize)]
#[serde(untagged, rename_all = "snake_case")]
pub enum VectorPersisted {
    Dense(DenseVector),
    Sparse(sparse::common::sparse_vector::SparseVector),
    MultiDense(MultiDenseVector),
}

impl Hash for VectorPersisted {
    fn hash<H: Hasher>(&self, state: &mut H) {
        mem::discriminant(self).hash(state);
        match self {
            VectorPersisted::Dense(vec) => {
                for v in vec {
                    OrderedFloat(*v).hash(state);
                }
            }
            VectorPersisted::Sparse(sparse) => {
                sparse.hash(state);
            }
            VectorPersisted::MultiDense(multi_vec) => {
                for vec in multi_vec {
                    for v in vec {
                        OrderedFloat(*v).hash(state);
                    }
                }
            }
        }
    }
}

impl VectorPersisted {
    pub fn new_sparse(indices: Vec<DimId>, values: Vec<DimWeight>) -> Self {
        Self::Sparse(sparse::common::sparse_vector::SparseVector { indices, values })
    }
}

impl Debug for VectorPersisted {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            VectorPersisted::Dense(vector) => {
                let first_elements = vector.iter().take(4).join(", ");
                write!(f, "Dense([{}, ... x {}])", first_elements, vector.len())
            }
            VectorPersisted::Sparse(vector) => {
                let first_elements = vector
                    .indices
                    .iter()
                    .zip(vector.values.iter())
                    .take(4)
                    .map(|(k, v)| format!("{k}->{v}"))
                    .join(", ");
                write!(
                    f,
                    "Sparse([{}, ... x {})",
                    first_elements,
                    vector.indices.len()
                )
            }
            VectorPersisted::MultiDense(vector) => {
                let first_vectors = vector
                    .iter()
                    .take(4)
                    .map(|v| {
                        let first_elements = v.iter().take(4).join(", ");
                        format!("[{}, ... x {}]", first_elements, v.len())
                    })
                    .join(", ");
                write!(f, "MultiDense([{}, ... x {})", first_vectors, vector.len())
            }
        }
    }
}

impl Validate for VectorPersisted {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            VectorPersisted::Dense(_) => Ok(()),
            VectorPersisted::Sparse(v) => v.validate(),
            VectorPersisted::MultiDense(m) => validate_multi_vector(m),
        }
    }
}

impl From<VectorInternal> for VectorPersisted {
    fn from(value: VectorInternal) -> Self {
        match value {
            VectorInternal::Dense(vector) => VectorPersisted::Dense(vector),
            VectorInternal::Sparse(vector) => VectorPersisted::Sparse(vector),
            VectorInternal::MultiDense(vector) => {
                VectorPersisted::MultiDense(vector.into_multi_vectors())
            }
        }
    }
}

#[cfg(feature = "api")]
impl From<api::rest::VectorOutput> for VectorPersisted {
    fn from(value: api::rest::VectorOutput) -> Self {
        match value {
            api::rest::VectorOutput::Dense(vector) => VectorPersisted::Dense(vector),
            api::rest::VectorOutput::Sparse(vector) => VectorPersisted::Sparse(vector),
            api::rest::VectorOutput::MultiDense(vector) => VectorPersisted::MultiDense(vector),
        }
    }
}

impl From<VectorPersisted> for VectorInternal {
    fn from(value: VectorPersisted) -> Self {
        match value {
            VectorPersisted::Dense(vector) => VectorInternal::Dense(vector),
            VectorPersisted::Sparse(vector) => VectorInternal::Sparse(vector),
            VectorPersisted::MultiDense(vector) => {
                // the REST vectors have been validated already
                // we can use an internal constructor
                VectorInternal::MultiDense(MultiDenseVectorInternal::new_unchecked(vector))
            }
        }
    }
}

fn retain_with_index<T, F>(vec: &mut Vec<T>, mut filter: F)
where
    F: FnMut(usize, &T) -> bool,
{
    let mut index = 0;

    vec.retain(|item| {
        let retain = filter(index, item);
        index += 1;
        retain
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_persisted_vectors_use_compact_byte_string() {
        let blob: Vec<u8> = (0..4096u32).map(|i| i as u8).collect();
        let point = PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: vec![("dense".to_string(), blob.clone())].into(),
            payload: None,
            payload_raw: None,
        };

        let encoded = serde_cbor::to_vec(&point).unwrap();
        assert!(
            encoded.len() < blob.len() + 128,
            "expected compact byte-string encoding, got {} bytes for a {}-byte blob",
            encoded.len(),
            blob.len(),
        );

        let decoded: PointStructRawPersisted = serde_cbor::from_slice(&encoded).unwrap();
        assert!(decoded == point, "round-trip mismatch");
    }

    #[test]
    fn raw_persisted_payload_uses_compact_byte_string() {
        let blob: Vec<u8> = (0..4096u32).map(|i| i as u8).collect();
        let point = PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: RawVectorsPersisted::default(),
            payload: None,
            payload_raw: Some(RawPayload::from_storage_bytes(blob.clone())),
        };

        let encoded = serde_cbor::to_vec(&point).unwrap();
        assert!(
            encoded.len() < blob.len() + 128,
            "expected compact byte-string encoding, got {} bytes for a {}-byte blob",
            encoded.len(),
            blob.len(),
        );

        let decoded: PointStructRawPersisted = serde_cbor::from_slice(&encoded).unwrap();
        assert!(decoded == point, "round-trip mismatch");
    }

    /// A point without a blob must encode exactly as it did before the field existed.
    #[test]
    fn raw_persisted_without_payload_blob_keeps_wal_encoding() {
        /// Mirror of [`PointStructRawPersisted`] without `payload_raw`.
        #[derive(Serialize)]
        #[serde(rename_all = "snake_case")]
        struct LegacyPointStructRawPersisted {
            id: PointIdType,
            #[serde(with = "raw_vectors_serde")]
            vectors: RawVectorsPersisted,
            payload: Option<Payload>,
        }

        let vectors = RawVectorsPersisted::from(vec![("dense".to_string(), vec![0_u8, 1, 2, 3])]);
        let legacy = LegacyPointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: vectors.clone(),
            payload: None,
        };
        let point = PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors,
            payload: None,
            payload_raw: None,
        };

        assert_eq!(
            serde_cbor::to_vec(&point).unwrap(),
            serde_cbor::to_vec(&legacy).unwrap(),
        );
    }

    /// The stored blob is decoded for the comparison rather than counting as a difference.
    #[test]
    fn raw_point_is_equal_to_decodes_stored_blob() {
        let record = SegmentRecordRaw {
            id: PointIdType::from(1),
            vectors: None,
            payload: Some(RawPayload::from_storage_bytes(br#"{"a":1}"#.to_vec())),
        };

        let mut point = PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: RawVectorsPersisted::default(),
            payload: Some(serde_json::from_str(r#"{"a":1}"#).unwrap()),
            payload_raw: None,
        };
        assert!(point.is_equal_to(&record));

        point.payload = Some(serde_json::from_str(r#"{"a":2}"#).unwrap());
        assert!(!point.is_equal_to(&record));

        point.payload = None;
        assert!(!point.is_equal_to(&record));
    }

    /// A stored blob that does not parse is unequal, so the point is upserted rather than
    /// silently skipped.
    #[test]
    fn raw_point_is_equal_to_rejects_malformed_blob() {
        let record = SegmentRecordRaw {
            id: PointIdType::from(1),
            vectors: None,
            payload: Some(RawPayload::from_storage_bytes(b"not json".to_vec())),
        };
        let point = PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: RawVectorsPersisted::default(),
            payload: Some(serde_json::from_str(r#"{"a":1}"#).unwrap()),
            payload_raw: None,
        };

        assert!(!point.is_equal_to(&record));
    }

    /// A blob survives the wire types unchanged, with no value tree built on either side.
    #[cfg(feature = "api")]
    #[test]
    fn raw_payload_round_trips_over_the_wire_types() {
        let payload: Payload =
            serde_json::from_str(r#"{"city": "Berlin", "count": 3, "nested": {"a": [1, 2]}}"#)
                .unwrap();
        let stored_bytes = serde_json::to_vec(&payload).unwrap();

        let point = PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: RawVectorsPersisted::from(vec![("dense".to_string(), vec![0_u8, 1, 2, 3])]),
            payload: None,
            payload_raw: Some(RawPayload::from_storage_bytes(stored_bytes.clone())),
        };

        let sent = api::grpc::qdrant::PointStructRaw::from(point);
        assert!(
            sent.payload.is_empty(),
            "a raw payload must not also be sent as a value tree",
        );
        let raw_payload = sent.raw_payload.as_ref().expect("blob must be sent");
        assert_eq!(raw_payload.payload_bytes, stored_bytes);
        assert_eq!(
            raw_payload.encoding(),
            api::grpc::RawPayloadEncoding::JsonBytes,
        );

        // The receiving side keeps the blob, which is what puts it in the WAL as it arrived.
        let received = PointStructRawPersisted::try_from(sent).unwrap();
        assert!(received.payload.is_none());
        assert_eq!(
            received.payload_raw.as_ref().map(|raw| &raw.payload_bytes),
            Some(&stored_bytes),
        );

        let mut applied = received;
        applied.decode_payload_raw().unwrap();
        assert_eq!(applied.payload, Some(payload));
    }

    /// Two payloads for one point is malformed, not something to silently pick from.
    #[cfg(feature = "api")]
    #[test]
    fn wire_point_with_both_payload_fields_is_rejected() {
        let mut sent = api::grpc::qdrant::PointStructRaw::from(PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: RawVectorsPersisted::default(),
            payload: Some(serde_json::from_str(r#"{"city":"Berlin"}"#).unwrap()),
            payload_raw: None,
        });
        assert!(!sent.payload.is_empty());
        sent.raw_payload = Some(api::grpc::RawPayload {
            payload_bytes: br#"{"city":"Berlin"}"#.to_vec(),
            encoding: api::grpc::RawPayloadEncoding::JsonBytes as i32,
        });

        let err = PointStructRawPersisted::try_from(sent)
            .expect_err("two payloads for one point must be rejected");

        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn decode_payload_raw_moves_blob_into_payload() {
        let mut point = PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: RawVectorsPersisted::default(),
            payload: None,
            payload_raw: Some(RawPayload::from_storage_bytes(br#"{"a":1}"#.to_vec())),
        };

        point.decode_payload_raw().unwrap();
        assert_eq!(
            point.payload,
            Some(serde_json::from_str(r#"{"a":1}"#).unwrap()),
        );
        assert!(point.payload_raw.is_none());

        // Decoding is idempotent.
        point.decode_payload_raw().unwrap();
        assert_eq!(
            point.payload,
            Some(serde_json::from_str(r#"{"a":1}"#).unwrap()),
        );

        // A malformed blob fails, and leaves the point holding it rather than nothing.
        let mut point = PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: RawVectorsPersisted::default(),
            payload: None,
            payload_raw: Some(RawPayload::from_storage_bytes(b"not json".to_vec())),
        };
        let err = point.decode_payload_raw().expect_err("must not parse");
        assert!(
            matches!(err, OperationError::MalformedPayloadBlob { .. }),
            "{err:?}",
        );
        assert!(point.payload.is_none());
        assert!(
            point.payload_raw.is_some(),
            "a failed decode must not consume the blob",
        );
    }

    fn dense(v: f32) -> VectorPersisted {
        VectorPersisted::Dense(vec![v])
    }

    #[test]
    fn retain_vector_names_strips_list_batch_and_delete() {
        let valid: HashSet<VectorNameBuf> = ["a".to_string()].into_iter().collect();

        // PointsList: the deleted name `b` is stripped, `a` survives.
        let mut list =
            PointOperations::UpsertPoints(PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: PointIdType::from(1),
                    vector: VectorStructPersisted::Named(
                        [("a".to_string(), dense(0.1)), ("b".to_string(), dense(0.2))]
                            .into_iter()
                            .collect(),
                    ),
                    payload: None,
                },
            ]));
        list.retain_vector_names(&valid);
        let PointOperations::UpsertPoints(PointInsertOperationsInternal::PointsList(points)) =
            &list
        else {
            unreachable!()
        };
        let VectorStructPersisted::Named(named) = &points[0].vector else {
            unreachable!()
        };
        assert_eq!(named.keys().cloned().collect::<Vec<_>>(), vec!["a"]);

        // PointsBatch: per-name entries are dropped, ids/payloads length untouched.
        let mut batch = PointOperations::UpsertPoints(PointInsertOperationsInternal::PointsBatch(
            BatchPersisted {
                ids: vec![1.into(), 2.into()],
                vectors: BatchVectorStructPersisted::Named(
                    [
                        ("a".to_string(), vec![dense(0.1), dense(0.2)]),
                        ("b".to_string(), vec![dense(0.3), dense(0.4)]),
                    ]
                    .into_iter()
                    .collect(),
                ),
                payloads: None,
            },
        ));
        batch.retain_vector_names(&valid);
        let PointOperations::UpsertPoints(PointInsertOperationsInternal::PointsBatch(batch)) =
            &batch
        else {
            unreachable!()
        };
        let BatchVectorStructPersisted::Named(named) = &batch.vectors else {
            unreachable!()
        };
        assert_eq!(named.keys().cloned().collect::<Vec<_>>(), vec!["a"]);
        assert_eq!(batch.ids.len(), 2);
    }

    /// The boundary does not parse the blob, so a malformed one only surfaces when the
    /// point is applied.
    #[cfg(feature = "api")]
    #[test]
    fn wire_malformed_blob_fails_at_apply_not_at_the_boundary() {
        let sent = api::grpc::qdrant::PointStructRaw::from(PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: RawVectorsPersisted::default(),
            payload: None,
            payload_raw: Some(RawPayload::from_storage_bytes(b"not json".to_vec())),
        });

        let mut received =
            PointStructRawPersisted::try_from(sent).expect("the boundary must not parse the blob");

        let err = received.decode_payload_raw().expect_err("must not parse");
        assert!(
            matches!(err, OperationError::MalformedPayloadBlob { .. }),
            "{err:?}",
        );
    }

    /// Unlike the bytes, the tag is checked at the boundary: a blob this node could never
    /// read must not reach the WAL.
    #[cfg(feature = "api")]
    #[test]
    fn wire_raw_payload_rejects_an_unknown_encoding() {
        let mut sent = api::grpc::qdrant::PointStructRaw::from(PointStructRawPersisted {
            id: PointIdType::from(1),
            vectors: RawVectorsPersisted::default(),
            payload: None,
            payload_raw: Some(RawPayload::from_storage_bytes(
                br#"{"city":"Berlin"}"#.to_vec(),
            )),
        });
        sent.raw_payload.as_mut().unwrap().encoding = 12345;

        let err = PointStructRawPersisted::try_from(sent)
            .expect_err("an unknown encoding must not be accepted");

        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(
            err.message().contains("Unknown raw payload encoding"),
            "unexpected message: {}",
            err.message(),
        );
    }
}
