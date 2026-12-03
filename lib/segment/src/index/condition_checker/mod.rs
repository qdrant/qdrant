mod r#enum;
#[cfg(feature = "testing")]
mod testing;

pub use r#enum::ConditionCheckerEnum;
#[cfg(feature = "testing")]
pub use testing::TestBitOfId;
