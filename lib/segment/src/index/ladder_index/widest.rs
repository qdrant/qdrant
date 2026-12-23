//! Portable loops compiled for the widest instruction set of the CPU, picked at run time.

/// AVX-512 F, BW, DQ and VL.
#[cfg(target_arch = "x86_64")]
#[inline]
pub(super) fn has_avx512() -> bool {
    std::arch::is_x86_feature_detected!("avx512f")
        && std::arch::is_x86_feature_detected!("avx512bw")
        && std::arch::is_x86_feature_detected!("avx512dq")
        && std::arch::is_x86_feature_detected!("avx512vl")
}

/// Defines a function that runs a portable body, an `#[inline(always)]` function, compiled for
/// the widest instruction set of this CPU. The compiler vectorizes its loops to the registers it
/// is given and never fuses a product with an addition, so every version gives the same bits.
macro_rules! widest {
    (
        $(#[$doc:meta])*
        $vis:vis fn $name:ident($($arg:ident: $ty:ty),* $(,)?) $(-> $ret:ty)? = $body:ident
    ) => {
        $(#[$doc])*
        #[inline]
        $vis fn $name($($arg: $ty),*) $(-> $ret)? {
            #[cfg(target_arch = "x86_64")]
            {
                #[target_feature(enable = "avx512f,avx512bw,avx512dq,avx512vl")]
                fn wide($($arg: $ty),*) $(-> $ret)? {
                    $body($($arg),*)
                }
                #[target_feature(enable = "avx2")]
                fn half($($arg: $ty),*) $(-> $ret)? {
                    $body($($arg),*)
                }
                if $crate::index::ladder_index::widest::has_avx512() {
                    // SAFETY: the CPU has the features.
                    return unsafe { wide($($arg),*) };
                }
                if std::arch::is_x86_feature_detected!("avx2") {
                    // SAFETY: the CPU has the feature.
                    return unsafe { half($($arg),*) };
                }
            }
            $body($($arg),*)
        }
    };
}

pub(super) use widest;
