/// How much the GLSL compiler optimizes a shader's SPIR-V.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShaderOptimization {
    /// shaderc's `-O`. Large shaders take a long time to compile at this level.
    Performance,
    /// No SPIR-V optimization; optimizing is left to the driver's pipeline compiler.
    Zero,
}

impl From<ShaderOptimization> for shaderc::OptimizationLevel {
    fn from(optimization: ShaderOptimization) -> Self {
        match optimization {
            ShaderOptimization::Performance => shaderc::OptimizationLevel::Performance,
            ShaderOptimization::Zero => shaderc::OptimizationLevel::Zero,
        }
    }
}
