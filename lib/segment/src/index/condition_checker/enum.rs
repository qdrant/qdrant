use std::borrow::Cow;
use std::sync::Arc;

use common::bitvec::BitVec;
use common::condition_checker::{
    CheckItem, ConditionChecker, ConstantConditionChecker, Rest, Select, default_check_batched,
};
use common::types::PointOffsetType;
use common::universal_io::MmapFile;

use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::condition_checker::ConditionCheckerDynCold;
#[cfg(feature = "testing")]
use crate::index::condition_checker::TestBitOfId;
use crate::index::field_index::bool_index::{
    BoolConditionChecker, ImmutableBoolIndex, MutableBoolIndex, ReadOnlyBoolIndex,
};
use crate::index::field_index::full_text_index::full_text_index_read::FullTextIndexRead as _;
use crate::index::field_index::full_text_index::{
    FullTextConditionChecker, FullTextIndex, ReadOnlyFullTextIndex,
};
use crate::index::field_index::geo_index::{
    GeoConditionChecker, GeoIndex, GeoIndexRead as _, ReadOnlyGeoIndex,
};
use crate::index::field_index::map_index::read_only::ReadOnlyMapIndex;
use crate::index::field_index::map_index::{MapConditionChecker, MapIndex};
use crate::index::field_index::null_index::{
    ImmutableNullIndex, MutableNullIndex, NullConditionChecker, ReadOnlyNullIndex,
};
use crate::index::field_index::numeric_index::{
    NumericIndexInner, RangeConditionChecker, ReadOnlyNumericIndexInner,
};
#[cfg(feature = "testing")]
use crate::index::plain_payload_index::PlainFilterContext;
use crate::index::query_optimization::filter_bits::PassingBits;
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::index::query_optimization::point_set::PointSet;
use crate::index::struct_payload_index::IdsConditionChecker;
use crate::types::{
    FloatPayloadType, GeoBoundingBox, GeoRadius, IntPayloadType, PolygonWrapper, UuidIntType,
};

type BoolCC<'a, Idx> = BoolConditionChecker<'a, Idx>;
type NullCC<'a, Idx> = NullConditionChecker<'a, Idx>;
type GeoCC<'a, R, C> = GeoConditionChecker<'a, R, C>;
type RangeRwCC<'a, T> = RangeConditionChecker<'a, NumericIndexInner<T>, T>;
type RangeRoCC<'a, S, T> = RangeConditionChecker<'a, ReadOnlyNumericIndexInner<T, S>, T>;
type FullTextCC<'a, Idx> = FullTextConditionChecker<'a, Idx>;
type MapWrCC<'a, T> = MapConditionChecker<'a, T, MapIndex<T>>;
type MapRoCC<'a, S, T> = MapConditionChecker<'a, T, ReadOnlyMapIndex<T, S>>;

/// All [`ConditionChecker`] implementations used in this [crate].
pub enum ConditionCheckerEnum<'a> {
    Constant(ConstantConditionChecker<OperationError>),
    Dyn(Box<dyn ConditionChecker<Error = OperationError> + 'a>),
    DynCold(ConditionCheckerDynCold<'a>),
    Filter(OptimizedFilter<'a>),
    Ids(IdsConditionChecker),
    /// Read for this filter, or resolved once and shared by several searches, see
    /// [`ResolvedPoints`](crate::index::query_optimization::resolved_points::ResolvedPoints).
    /// Behind an `Arc` so sharing never copies the set.
    Points(Arc<PointSet>),
    #[cfg(feature = "testing")]
    Plain(PlainFilterContext<'a>),
    #[cfg(feature = "testing")]
    TestBitOfId(TestBitOfId),

    // bool index
    BoolImmutable(BoolCC<'a, ImmutableBoolIndex>),
    BoolMutable(BoolCC<'a, MutableBoolIndex>),
    BoolRoMmap(BoolCC<'a, ReadOnlyBoolIndex<MmapFile>>),

    // null index
    NullImmutable(NullCC<'a, ImmutableNullIndex>),
    NullMutable(NullCC<'a, MutableNullIndex>),
    NullRoMmap(NullCC<'a, ReadOnlyNullIndex<MmapFile>>),

    // geo index
    GeoRadiusWritable(GeoCC<'a, GeoIndex, GeoRadius>),
    GeoBoundingBoxWritable(GeoCC<'a, GeoIndex, GeoBoundingBox>),
    GeoPolygonWritable(GeoCC<'a, GeoIndex, PolygonWrapper>),

    GeoRadiusRoMmap(GeoCC<'a, ReadOnlyGeoIndex<MmapFile>, GeoRadius>),
    GeoBoundingBoxRoMmap(GeoCC<'a, ReadOnlyGeoIndex<MmapFile>, GeoBoundingBox>),
    GeoPolygonRoMmap(GeoCC<'a, ReadOnlyGeoIndex<MmapFile>, PolygonWrapper>),

    // numeric index
    NumericFloatWritable(RangeRwCC<'a, FloatPayloadType>),
    NumericIntWritable(RangeRwCC<'a, IntPayloadType>),
    NumericUuidWritable(RangeRwCC<'a, UuidIntType>),

    NumericFloatRoMmap(RangeRoCC<'a, MmapFile, FloatPayloadType>),
    NumericIntRoMmap(RangeRoCC<'a, MmapFile, IntPayloadType>),
    NumericUuidRoMmap(RangeRoCC<'a, MmapFile, UuidIntType>),

    // full-text index
    FullTextWritable(FullTextCC<'a, FullTextIndex>),
    FullTextRoMmap(FullTextCC<'a, ReadOnlyFullTextIndex<MmapFile>>),

    // map index
    MapIntWritable(MapWrCC<'a, IntPayloadType>),
    MapStrWritable(MapWrCC<'a, str>),
    MapUuidWritable(MapWrCC<'a, UuidIntType>),

    MapIntRoMmap(MapRoCC<'a, MmapFile, IntPayloadType>),
    MapStrRoMmap(MapRoCC<'a, MmapFile, str>),
    MapUuidRoMmap(MapRoCC<'a, MmapFile, UuidIntType>),
}

impl ConditionCheckerEnum<'_> {
    /// Whether checking a point reads its values from a cold on-disk index.
    ///
    /// Such indexes pay synchronous disk reads per point when checked one by one;
    /// [`ConditionChecker::check_batched`] lets them amortize those reads over a
    /// whole batch, by prefetching or skipping them.
    /// Every other checker answers from memory, so batching it gains nothing.
    pub fn reads_cold_index(&self) -> bool {
        match self {
            Self::Filter(c) => c.reads_cold_index(),
            Self::DynCold(_) => true,
            Self::Constant(_) | Self::Dyn(_) | Self::Ids(_) | Self::Points(_) => false,
            #[cfg(feature = "testing")]
            Self::Plain(_) | Self::TestBitOfId(_) => false,
            Self::BoolImmutable(_) | Self::BoolMutable(_) | Self::BoolRoMmap(_) => false,
            Self::NullImmutable(_) | Self::NullMutable(_) | Self::NullRoMmap(_) => false,
            Self::FullTextWritable(c) => c.index().is_cold(),
            Self::FullTextRoMmap(c) => c.index().is_cold(),
            Self::GeoRadiusWritable(c) => c.index().is_cold(),
            Self::GeoBoundingBoxWritable(c) => c.index().is_cold(),
            Self::GeoPolygonWritable(c) => c.index().is_cold(),
            Self::GeoRadiusRoMmap(c) => c.index().is_cold(),
            Self::GeoBoundingBoxRoMmap(c) => c.index().is_cold(),
            Self::GeoPolygonRoMmap(c) => c.index().is_cold(),
            Self::NumericFloatWritable(c) => c.index().is_cold(),
            Self::NumericIntWritable(c) => c.index().is_cold(),
            Self::NumericUuidWritable(c) => c.index().is_cold(),
            Self::NumericFloatRoMmap(c) => c.index().is_cold(),
            Self::NumericIntRoMmap(c) => c.index().is_cold(),
            Self::NumericUuidRoMmap(c) => c.index().is_cold(),
            Self::MapIntWritable(c) => c.index().is_cold(),
            Self::MapStrWritable(c) => c.index().is_cold(),
            Self::MapUuidWritable(c) => c.index().is_cold(),
            Self::MapIntRoMmap(c) => c.index().is_cold(),
            Self::MapStrRoMmap(c) => c.index().is_cold(),
            Self::MapUuidRoMmap(c) => c.index().is_cold(),
        }
    }
}

impl ConditionCheckerEnum<'_> {
    /// The points that match, a bit for each of `total_points`, if the condition is answered from a
    /// set of points in RAM, or is a filter of such conditions.
    pub fn passing_bits(&self, total_points: usize) -> Option<PassingBits<'_>> {
        match self {
            Self::Points(set) => set.as_bits(total_points),
            Self::Filter(filter) => filter.passing_bits(total_points).map(Cow::Owned),
            Self::Constant(constant) => {
                let every = constant.check_infallible(0);
                Some(Cow::Owned(BitVec::repeat(every, total_points)))
            }
            #[cfg(feature = "testing")]
            Self::Plain(_) | Self::TestBitOfId(_) => None,
            Self::DynCold(_)
            | Self::Dyn(_)
            | Self::Ids(_)
            | Self::BoolImmutable(_)
            | Self::BoolMutable(_)
            | Self::BoolRoMmap(_)
            | Self::NullImmutable(_)
            | Self::NullMutable(_)
            | Self::NullRoMmap(_)
            | Self::FullTextWritable(_)
            | Self::FullTextRoMmap(_)
            | Self::GeoRadiusWritable(_)
            | Self::GeoBoundingBoxWritable(_)
            | Self::GeoPolygonWritable(_)
            | Self::GeoRadiusRoMmap(_)
            | Self::GeoBoundingBoxRoMmap(_)
            | Self::GeoPolygonRoMmap(_)
            | Self::NumericFloatWritable(_)
            | Self::NumericIntWritable(_)
            | Self::NumericUuidWritable(_)
            | Self::NumericFloatRoMmap(_)
            | Self::NumericIntRoMmap(_)
            | Self::NumericUuidRoMmap(_)
            | Self::MapIntWritable(_)
            | Self::MapStrWritable(_)
            | Self::MapUuidWritable(_)
            | Self::MapIntRoMmap(_)
            | Self::MapStrRoMmap(_)
            | Self::MapUuidRoMmap(_) => None,
        }
    }
}

impl ConditionChecker for ConditionCheckerEnum<'_> {
    type Error = OperationError;

    fn check_batched<K: CheckItem>(
        &self,
        ids: &mut [K],
        select: Select,
        rest: Rest,
    ) -> OperationResult<usize> {
        match self {
            Self::Dyn(c) => default_check_batched(ids, select, rest, |id| c.check(id)),
            Self::DynCold(c) => c.check_batched(ids, select, rest),
            Self::Constant(c) => c.check_batched(ids, select, rest),
            Self::Filter(c) => c.check_batched(ids, select, rest),
            Self::Ids(c) => c.check_batched(ids, select, rest),
            Self::Points(c) => c.check_batched(ids, select, rest),
            #[cfg(feature = "testing")]
            Self::Plain(c) => c.check_batched(ids, select, rest),
            #[cfg(feature = "testing")]
            Self::TestBitOfId(c) => c.check_batched(ids, select, rest),
            Self::BoolImmutable(c) => c.check_batched(ids, select, rest),
            Self::BoolMutable(c) => c.check_batched(ids, select, rest),
            Self::BoolRoMmap(c) => c.check_batched(ids, select, rest),
            Self::NullImmutable(c) => c.check_batched(ids, select, rest),
            Self::NullMutable(c) => c.check_batched(ids, select, rest),
            Self::NullRoMmap(c) => c.check_batched(ids, select, rest),
            Self::GeoRadiusWritable(c) => c.check_batched(ids, select, rest),
            Self::GeoBoundingBoxWritable(c) => c.check_batched(ids, select, rest),
            Self::GeoPolygonWritable(c) => c.check_batched(ids, select, rest),
            Self::GeoRadiusRoMmap(c) => c.check_batched(ids, select, rest),
            Self::GeoBoundingBoxRoMmap(c) => c.check_batched(ids, select, rest),
            Self::GeoPolygonRoMmap(c) => c.check_batched(ids, select, rest),
            Self::NumericFloatWritable(c) => c.check_batched(ids, select, rest),
            Self::NumericIntWritable(c) => c.check_batched(ids, select, rest),
            Self::NumericUuidWritable(c) => c.check_batched(ids, select, rest),
            Self::NumericFloatRoMmap(c) => c.check_batched(ids, select, rest),
            Self::NumericIntRoMmap(c) => c.check_batched(ids, select, rest),
            Self::NumericUuidRoMmap(c) => c.check_batched(ids, select, rest),
            Self::FullTextWritable(c) => c.check_batched(ids, select, rest),
            Self::FullTextRoMmap(c) => c.check_batched(ids, select, rest),
            Self::MapIntWritable(c) => c.check_batched(ids, select, rest),
            Self::MapStrWritable(c) => c.check_batched(ids, select, rest),
            Self::MapUuidWritable(c) => c.check_batched(ids, select, rest),
            Self::MapIntRoMmap(c) => c.check_batched(ids, select, rest),
            Self::MapStrRoMmap(c) => c.check_batched(ids, select, rest),
            Self::MapUuidRoMmap(c) => c.check_batched(ids, select, rest),
        }
    }

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        match self {
            Self::Constant(c) => c.check(point_id),
            Self::Dyn(c) => c.check(point_id),
            Self::DynCold(c) => c.check(point_id),
            Self::Filter(c) => c.check(point_id),
            Self::Ids(c) => c.check(point_id),
            Self::Points(c) => c.check(point_id),
            #[cfg(feature = "testing")]
            Self::Plain(c) => c.check(point_id),
            #[cfg(feature = "testing")]
            Self::TestBitOfId(c) => c.check(point_id),
            Self::BoolImmutable(c) => c.check(point_id),
            Self::BoolMutable(c) => c.check(point_id),
            Self::BoolRoMmap(c) => c.check(point_id),
            Self::NullImmutable(c) => c.check(point_id),
            Self::NullMutable(c) => c.check(point_id),
            Self::NullRoMmap(c) => c.check(point_id),
            Self::GeoRadiusWritable(c) => c.check(point_id),
            Self::GeoBoundingBoxWritable(c) => c.check(point_id),
            Self::GeoPolygonWritable(c) => c.check(point_id),
            Self::GeoRadiusRoMmap(c) => c.check(point_id),
            Self::GeoBoundingBoxRoMmap(c) => c.check(point_id),
            Self::GeoPolygonRoMmap(c) => c.check(point_id),
            Self::NumericFloatWritable(c) => c.check(point_id),
            Self::NumericIntWritable(c) => c.check(point_id),
            Self::NumericUuidWritable(c) => c.check(point_id),
            Self::NumericFloatRoMmap(c) => c.check(point_id),
            Self::NumericIntRoMmap(c) => c.check(point_id),
            Self::NumericUuidRoMmap(c) => c.check(point_id),
            Self::FullTextWritable(c) => c.check(point_id),
            Self::FullTextRoMmap(c) => c.check(point_id),
            Self::MapIntWritable(c) => c.check(point_id),
            Self::MapStrWritable(c) => c.check(point_id),
            Self::MapUuidWritable(c) => c.check(point_id),
            Self::MapIntRoMmap(c) => c.check(point_id),
            Self::MapStrRoMmap(c) => c.check(point_id),
            Self::MapUuidRoMmap(c) => c.check(point_id),
        }
    }

    fn check_infallible(&self, point_id: PointOffsetType) -> bool {
        match self {
            Self::Constant(c) => c.check_infallible(point_id),
            Self::Dyn(c) => c.check_infallible(point_id),
            Self::DynCold(c) => c.check_infallible(point_id),
            Self::Filter(c) => c.check_infallible(point_id),
            Self::Ids(c) => c.check_infallible(point_id),
            Self::Points(c) => c.check_infallible(point_id),
            #[cfg(feature = "testing")]
            Self::Plain(c) => c.check_infallible(point_id),
            #[cfg(feature = "testing")]
            Self::TestBitOfId(c) => c.check_infallible(point_id),
            Self::BoolImmutable(c) => c.check_infallible(point_id),
            Self::BoolMutable(c) => c.check_infallible(point_id),
            Self::BoolRoMmap(c) => c.check_infallible(point_id),
            Self::NullImmutable(c) => c.check_infallible(point_id),
            Self::NullMutable(c) => c.check_infallible(point_id),
            Self::NullRoMmap(c) => c.check_infallible(point_id),
            Self::GeoRadiusWritable(c) => c.check_infallible(point_id),
            Self::GeoBoundingBoxWritable(c) => c.check_infallible(point_id),
            Self::GeoPolygonWritable(c) => c.check_infallible(point_id),
            Self::GeoRadiusRoMmap(c) => c.check_infallible(point_id),
            Self::GeoBoundingBoxRoMmap(c) => c.check_infallible(point_id),
            Self::GeoPolygonRoMmap(c) => c.check_infallible(point_id),
            Self::NumericFloatWritable(c) => c.check_infallible(point_id),
            Self::NumericIntWritable(c) => c.check_infallible(point_id),
            Self::NumericUuidWritable(c) => c.check_infallible(point_id),
            Self::NumericFloatRoMmap(c) => c.check_infallible(point_id),
            Self::NumericIntRoMmap(c) => c.check_infallible(point_id),
            Self::NumericUuidRoMmap(c) => c.check_infallible(point_id),
            Self::FullTextWritable(c) => c.check_infallible(point_id),
            Self::FullTextRoMmap(c) => c.check_infallible(point_id),
            Self::MapIntWritable(c) => c.check_infallible(point_id),
            Self::MapStrWritable(c) => c.check_infallible(point_id),
            Self::MapUuidWritable(c) => c.check_infallible(point_id),
            Self::MapIntRoMmap(c) => c.check_infallible(point_id),
            Self::MapStrRoMmap(c) => c.check_infallible(point_id),
            Self::MapUuidRoMmap(c) => c.check_infallible(point_id),
        }
    }
}
