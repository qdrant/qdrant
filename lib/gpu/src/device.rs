use std::ffi::{CString, c_char};
use std::sync::Arc;

use ash::vk;
use gpu_allocator::vulkan::{Allocation, AllocationCreateDesc, Allocator, AllocatorCreateDesc};
use parking_lot::Mutex;

use crate::memory_budget::{MemoryBudgetSupport, device_local_heap_index, query_memory_budget};
use crate::*;

/// GPU device structure.
/// It's a wrapper around Vulkan device.
pub struct Device {
    /// Instance that owns the device.
    instance: Arc<Instance>,

    /// Native Vulkan device handle.
    vk_device: ash::Device,

    /// Hardware device name.
    name: String,

    /// GPU memory allocator from `gpu-allocator` crate.
    /// It's an Option because of drop order. We need to drop it before the device.
    /// But `Allocator` is destroyed by it's own drop.
    gpu_allocator: Option<Mutex<Allocator>>,

    /// All found compute queues.
    compute_queues: Vec<Queue>,

    /// All found transfer queues.
    _transfer_queues: Vec<Queue>,

    /// GPU subgroup (warp in CUDA terms) size.
    subgroup_size: usize,

    /// Is subgroup size (warp) dynamic.
    /// If true, we need to use additional subgroup size control in the pipeline.
    /// And use Vulkan extension that allows to set subgroup size.
    is_dynamic_subgroup_size: bool,

    /// Maximum work group size for compute shaders.
    /// It's used in bounds checking in Context.
    max_compute_work_group_count: [usize; 3],

    /// Maximum GPU buffer size.
    max_buffer_size: usize,

    /// Native Vulkan physical device handle, for memory budget queries.
    vk_physical_device: vk::PhysicalDevice,

    /// Index of the memory heap `memory_budget` reports on.
    memory_budget_heap_index: usize,

    /// Whether `VK_EXT_memory_budget` is enabled.
    memory_budget_support: MemoryBudgetSupport,

    /// `maxComputeSharedMemorySize` in bytes.
    max_compute_shared_memory_size: usize,

    /// `maxMemoryAllocationSize` in bytes (Vulkan 1.1 Maintenance3 properties).
    max_memory_allocation_size: usize,

    /// `maxPerStageDescriptorStorageBuffers`.
    max_per_stage_descriptor_storage_buffers: usize,

    /// `maxDescriptorSetStorageBuffers`.
    max_descriptor_set_storage_buffers: usize,

    /// `maxComputeWorkGroupInvocations`.
    max_compute_work_group_invocations: usize,

    /// `maxComputeWorkGroupSize`.
    max_compute_work_group_size: [usize; 3],

    /// `maxComputeWorkgroupSubgroups` (Vulkan 1.3 properties).
    max_compute_workgroup_subgroups: usize,

    /// Selected queue index to use.
    queue_index: usize,

    /// Does the device support half precision floats.
    has_half_precision: bool,

    /// Does the device support double precision floats in shaders.
    has_double_precision: bool,

    /// Can a compute pipeline require its subgroups to be full (`computeFullSubgroups`).
    has_full_subgroups: bool,

    /// Is `VK_KHR_cooperative_matrix` enabled: matrix products on the device's matrix hardware.
    has_cooperative_matrix: bool,

    /// Whether the cooperative matrices include the product of two 16 x 16 matrices of half
    /// floats accumulated in f32, per subgroup.
    has_cooperative_matrix_f16: bool,

    /// Whether the cooperative matrices include the product of a 16 x 32 matrix of signed
    /// bytes by a 32 x 16 one into a 16 x 16 one of 32-bit integers, within a subgroup.
    has_cooperative_matrix_i8: bool,
}

// GPU execution queue.
#[derive(Clone)]
pub struct Queue {
    // Native Vulkan queue handler.
    pub vk_queue: vk::Queue,

    // Queue family index for the native Vulkan queue.
    pub vk_queue_family_index: usize,

    // Index in the family for the native Vulkan queue.
    pub vk_queue_index: usize,
}

impl Device {
    pub fn new(
        instance: Arc<Instance>,
        vk_physical_device: &PhysicalDevice,
    ) -> GpuResult<Arc<Device>> {
        Self::new_with_params(instance, vk_physical_device, 0, false)
    }

    pub fn new_with_params(
        instance: Arc<Instance>,
        vk_physical_device: &PhysicalDevice,
        queue_index: usize,
        skip_half_precision: bool,
    ) -> GpuResult<Arc<Device>> {
        #[allow(unused_mut)]
        let mut extensions_cstr: Vec<CString> = vec![CString::from(ash::khr::maintenance1::NAME)];
        let available = unsafe {
            instance
                .vk_instance()
                .enumerate_device_extension_properties(vk_physical_device.vk_physical_device)?
        };

        // Portability drivers (MoltenVK) list `VK_KHR_portability_subset` and require it to be
        // enabled. Conformant drivers on macOS (KosmicKrisp) don't list it, and device creation
        // fails if it is requested, so enable it only when the device lists it.
        #[cfg(target_os = "macos")]
        if available.iter().any(|extension| {
            let name = unsafe { std::ffi::CStr::from_ptr(extension.extension_name.as_ptr()) };
            name == ash::khr::portability_subset::NAME
        }) {
            extensions_cstr.push(CString::from(ash::khr::portability_subset::NAME));
        }

        let memory_budget_support = {
            let lists_budget = available.iter().any(|extension| {
                let name = unsafe { std::ffi::CStr::from_ptr(extension.extension_name.as_ptr()) };
                name == ash::ext::memory_budget::NAME
            });
            if lists_budget {
                extensions_cstr.push(CString::from(ash::ext::memory_budget::NAME));
                MemoryBudgetSupport::Extension
            } else {
                MemoryBudgetSupport::HeapSizeOnly
            }
        };

        let lists_cooperative_matrix = {
            available.iter().any(|extension| {
                let name = unsafe { std::ffi::CStr::from_ptr(extension.extension_name.as_ptr()) };
                name == ash::khr::cooperative_matrix::NAME
            })
        };

        let vk_queue_families = unsafe {
            instance
                .vk_instance()
                .get_physical_device_queue_family_properties(vk_physical_device.vk_physical_device)
        };

        let max_queue_priorities_counts: Vec<Vec<f32>> = vk_queue_families
            .iter()
            .map(|vk_queue_family| vec![0.; vk_queue_family.queue_count as usize])
            .collect();

        let queue_create_infos: Vec<vk::DeviceQueueCreateInfo> = max_queue_priorities_counts
            .iter()
            .enumerate()
            .map(|(queue_family_index, queue_priorities)| {
                vk::DeviceQueueCreateInfo::default()
                    .flags(vk::DeviceQueueCreateFlags::empty())
                    .queue_family_index(queue_family_index as u32)
                    .queue_priorities(queue_priorities.as_slice())
            })
            .collect();

        // Define Vulkan features that we need.
        let mut enabled_physical_device_features_1_1 =
            vk::PhysicalDeviceVulkan11Features::default();
        let mut enabled_physical_device_features_1_2 =
            vk::PhysicalDeviceVulkan12Features::default();
        let mut enabled_physical_device_features_1_3 =
            vk::PhysicalDeviceVulkan13Features::default();
        let mut enabled_cooperative_matrix_features =
            vk::PhysicalDeviceCooperativeMatrixFeaturesKHR::default();
        let mut enabled_physical_devices_features = vk::PhysicalDeviceFeatures2::default()
            .push_next(&mut enabled_physical_device_features_1_1)
            .push_next(&mut enabled_physical_device_features_1_2)
            .push_next(&mut enabled_physical_device_features_1_3);
        if lists_cooperative_matrix {
            enabled_physical_devices_features = enabled_physical_devices_features
                .push_next(&mut enabled_cooperative_matrix_features);
        }
        unsafe {
            instance.vk_instance().get_physical_device_features2(
                vk_physical_device.vk_physical_device,
                &mut enabled_physical_devices_features,
            );
        };

        // Doubles are optional: shaders that need a correctly rounded quotient make it of them.
        let has_double_precision =
            enabled_physical_devices_features.features.shader_float64 == vk::TRUE;
        let physical_device_features =
            vk::PhysicalDeviceFeatures::default().shader_float64(has_double_precision);

        // From Vulkan 1.1 we need storage buffer 16 bit access.
        if !enabled_physical_device_features_1_1.storage_buffer16_bit_access == 0 {
            return Err(GpuError::NotSupported(
                "Storage buffer 16 bit access is not supported".to_string(),
            ));
        }
        let mut physical_device_features_1_1 =
            vk::PhysicalDeviceVulkan11Features::default().storage_buffer16_bit_access(true);

        // From Vulkan 1.2 we need int8/float16 support.
        if !enabled_physical_device_features_1_2.shader_int8 == 0 {
            return Err(GpuError::NotSupported("Int8 is not supported".to_string()));
        }
        let has_half_precision =
            !skip_half_precision && enabled_physical_device_features_1_2.shader_float16 == 1;
        if !has_half_precision {
            log::warn!("Half precision is not supported, falling back to full precision floats");
        }
        if !enabled_physical_device_features_1_2.storage_buffer8_bit_access == 0 {
            return Err(GpuError::NotSupported(
                "Storage buffer 8 bit access is not supported".to_string(),
            ));
        }
        let mut physical_device_features_1_2 = vk::PhysicalDeviceVulkan12Features::default()
            .shader_int8(true)
            .shader_float16(has_half_precision)
            .storage_buffer8_bit_access(true);

        // Cooperative matrices are optional, and their float matrices need half precision.
        // Their shaders declare the Vulkan memory model. With it enabled, the atomics of the
        // other shaders, of device scope, need its device scope too.
        let has_cooperative_matrix = lists_cooperative_matrix
            && has_half_precision
            && enabled_physical_device_features_1_2.vulkan_memory_model == vk::TRUE
            && enabled_physical_device_features_1_2.vulkan_memory_model_device_scope == vk::TRUE
            && enabled_cooperative_matrix_features.cooperative_matrix == vk::TRUE;
        physical_device_features_1_2 = physical_device_features_1_2
            .vulkan_memory_model(has_cooperative_matrix)
            .vulkan_memory_model_device_scope(has_cooperative_matrix);
        let (has_cooperative_matrix_f16, has_cooperative_matrix_i8) = if has_cooperative_matrix {
            let loader = ash::khr::cooperative_matrix::Instance::new(
                instance.entry(),
                instance.vk_instance(),
            );
            // Without the shapes the device has no products the shaders could use: not an
            // error of the device, the extension is optional
            let shapes = unsafe {
                loader.get_physical_device_cooperative_matrix_properties(
                    vk_physical_device.vk_physical_device,
                )
            }
            .unwrap_or_else(|error| {
                log::warn!("Cooperative matrix shapes can't be queried: {error}");
                Vec::new()
            });
            // A subgroup's product of a 16 x k matrix of `operand` by a k x 16 one into a
            // 16 x 16 matrix of `result`.
            let has_product = |k_size, operand, result| {
                shapes.iter().any(|shape| {
                    shape.m_size == 16
                        && shape.n_size == 16
                        && shape.k_size == k_size
                        && shape.a_type == operand
                        && shape.b_type == operand
                        && shape.c_type == result
                        && shape.result_type == result
                        // The shaders' products don't ask for saturation
                        && shape.saturating_accumulation == vk::FALSE
                        && shape.scope == vk::ScopeKHR::SUBGROUP
                })
            };
            (
                has_product(
                    16,
                    vk::ComponentTypeKHR::FLOAT16,
                    vk::ComponentTypeKHR::FLOAT32,
                ),
                has_product(
                    32,
                    vk::ComponentTypeKHR::SINT8,
                    vk::ComponentTypeKHR::SINT32,
                ),
            )
        } else {
            (false, false)
        };

        let mut cooperative_matrix_features =
            vk::PhysicalDeviceCooperativeMatrixFeaturesKHR::default().cooperative_matrix(true);
        if has_cooperative_matrix {
            extensions_cstr.push(CString::from(ash::khr::cooperative_matrix::NAME));
        }

        // From Vulkan 1.3 we need subgroup size control if it's dynamic.
        // Full subgroups are optional: shaders that give each subgroup a part of the work
        // need every subgroup to be whole.
        let has_full_subgroups =
            enabled_physical_device_features_1_3.compute_full_subgroups == vk::TRUE;
        let mut physical_device_features_1_3 = vk::PhysicalDeviceVulkan13Features::default()
            .compute_full_subgroups(has_full_subgroups);

        let max_compute_work_group_count;
        let max_buffer_size;
        let max_compute_shared_memory_size;
        let max_memory_allocation_size;
        let max_per_stage_descriptor_storage_buffers;
        let max_descriptor_set_storage_buffers;
        let max_compute_work_group_invocations;
        let max_compute_work_group_size;
        let max_compute_workgroup_subgroups;
        let mut is_dynamic_subgroup_size = false;
        let subgroup_size = {
            let props = unsafe {
                instance
                    .vk_instance()
                    .get_physical_device_properties(vk_physical_device.vk_physical_device)
            };
            max_compute_work_group_count = [
                props.limits.max_compute_work_group_count[0] as usize,
                props.limits.max_compute_work_group_count[1] as usize,
                props.limits.max_compute_work_group_count[2] as usize,
            ];
            max_buffer_size = props.limits.max_storage_buffer_range as usize;
            max_compute_shared_memory_size = props.limits.max_compute_shared_memory_size as usize;
            max_per_stage_descriptor_storage_buffers =
                props.limits.max_per_stage_descriptor_storage_buffers as usize;
            max_descriptor_set_storage_buffers =
                props.limits.max_descriptor_set_storage_buffers as usize;
            max_compute_work_group_invocations =
                props.limits.max_compute_work_group_invocations as usize;
            max_compute_work_group_size = [
                props.limits.max_compute_work_group_size[0] as usize,
                props.limits.max_compute_work_group_size[1] as usize,
                props.limits.max_compute_work_group_size[2] as usize,
            ];
            let mut subgroup_properties = vk::PhysicalDeviceSubgroupProperties::default();
            let mut maintenance3_properties = vk::PhysicalDeviceMaintenance3Properties::default();
            let mut vulkan_1_3_properties = vk::PhysicalDeviceVulkan13Properties::default();
            let mut props2 = vk::PhysicalDeviceProperties2::default()
                .push_next(&mut subgroup_properties)
                .push_next(&mut maintenance3_properties)
                .push_next(&mut vulkan_1_3_properties);
            unsafe {
                instance.vk_instance().get_physical_device_properties2(
                    vk_physical_device.vk_physical_device,
                    &mut props2,
                );
            }

            max_memory_allocation_size =
                maintenance3_properties.max_memory_allocation_size as usize;
            max_compute_workgroup_subgroups =
                vulkan_1_3_properties.max_compute_workgroup_subgroups as usize;

            let subgroup_size = if vulkan_1_3_properties.min_subgroup_size
                != vulkan_1_3_properties.max_subgroup_size
            {
                if !enabled_physical_device_features_1_3.subgroup_size_control == 0 {
                    return Err(GpuError::NotSupported(
                        "Subgroup size control is not supported".to_string(),
                    ));
                }
                physical_device_features_1_3 =
                    physical_device_features_1_3.subgroup_size_control(true);

                if !vulkan_1_3_properties
                    .required_subgroup_size_stages
                    .contains(vk::ShaderStageFlags::COMPUTE)
                {
                    // A strange situation where subgroup size can be different but we cannot set it.
                    // We cannot handle this case (we have to know subgroup size), so skip device creation.
                    return Err(GpuError::NotSupported(
                        "Subgroup size is dynamic but not supported for compute stage".to_string(),
                    ));
                }
                is_dynamic_subgroup_size = true;
                // prefer max subgroup size
                vulkan_1_3_properties.max_subgroup_size as usize
            } else {
                subgroup_properties.subgroup_size as usize
            };

            log::info!("Create GPU device {}", vk_physical_device.name);
            log::debug!("GPU subgroup size: {subgroup_size}");
            subgroup_size
        };

        // convert extension names to raw pointers to provide to Vulkan
        Self::check_extensions_list(
            &instance,
            vk_physical_device.vk_physical_device,
            &extensions_cstr,
        )?;
        let extension_names_raw: Vec<*const c_char> = extensions_cstr
            .iter()
            .map(|raw_name| raw_name.as_ptr())
            .collect();

        let mut device_create_info = vk::DeviceCreateInfo::default()
            .flags(vk::DeviceCreateFlags::empty())
            .queue_create_infos(&queue_create_infos)
            .enabled_extension_names(&extension_names_raw)
            .enabled_features(&physical_device_features)
            .push_next(&mut physical_device_features_1_1)
            .push_next(&mut physical_device_features_1_2)
            .push_next(&mut physical_device_features_1_3);
        if has_cooperative_matrix {
            device_create_info = device_create_info.push_next(&mut cooperative_matrix_features);
        }

        let vk_device_result = unsafe {
            instance.vk_instance().create_device(
                vk_physical_device.vk_physical_device,
                &device_create_info,
                instance.cpu_allocation_callbacks(),
            )
        };

        let vk_device = match vk_device_result {
            Ok(vk_device) => vk_device,
            Err(e) => return Err(GpuError::from(e)),
        };

        let memory_budget_heap_index = {
            let memory_properties = unsafe {
                instance
                    .vk_instance()
                    .get_physical_device_memory_properties(vk_physical_device.vk_physical_device)
            };
            device_local_heap_index(&memory_properties)
        };

        let mut compute_queues = Vec::new();
        let mut transfer_queues = Vec::new();

        for (vk_queue_family_index, vk_queue_family) in vk_queue_families.iter().enumerate() {
            for vk_queue_index in 0..vk_queue_family.queue_count as usize {
                let vk_queue = unsafe {
                    vk_device.get_device_queue(vk_queue_family_index as u32, vk_queue_index as u32)
                };
                let queue = Queue {
                    vk_queue,
                    vk_queue_family_index,
                    vk_queue_index,
                };

                let queue_flags = vk_queue_family.queue_flags;
                if vk_queue != vk::Queue::null() {
                    if queue_flags.contains(vk::QueueFlags::TRANSFER) {
                        transfer_queues.push(queue.clone());
                    }
                    if queue_flags.contains(vk::QueueFlags::COMPUTE) {
                        compute_queues.push(queue);
                    }
                }
            }
        }

        let gpu_allocator_result = Allocator::new(&AllocatorCreateDesc {
            instance: instance.vk_instance().clone(),
            device: vk_device.clone(),
            physical_device: vk_physical_device.vk_physical_device,
            debug_settings: Default::default(),
            buffer_device_address: false,
            allocation_sizes: Default::default(),
        });

        let gpu_allocator = match gpu_allocator_result {
            Ok(gpu_allocator) => Some(Mutex::new(gpu_allocator)),
            Err(e) => {
                unsafe {
                    vk_device.destroy_device(instance.cpu_allocation_callbacks());
                }
                return Err(GpuError::from(e));
            }
        };

        Ok(Arc::new(Device {
            instance: instance.clone(),
            vk_device,
            gpu_allocator,
            compute_queues,
            _transfer_queues: transfer_queues,
            subgroup_size,
            max_compute_work_group_count,
            max_buffer_size,
            is_dynamic_subgroup_size,
            queue_index,
            vk_physical_device: vk_physical_device.vk_physical_device,
            memory_budget_heap_index,
            memory_budget_support,
            max_compute_shared_memory_size,
            max_memory_allocation_size,
            max_per_stage_descriptor_storage_buffers,
            max_descriptor_set_storage_buffers,
            max_compute_work_group_invocations,
            max_compute_work_group_size,
            max_compute_workgroup_subgroups,
            name: vk_physical_device.name.clone(),
            has_half_precision,
            has_double_precision,
            has_full_subgroups,
            has_cooperative_matrix,
            has_cooperative_matrix_f16,
            has_cooperative_matrix_i8,
        }))
    }

    /// Get CPU allocator.
    pub fn cpu_allocation_callbacks(&self) -> Option<&vk::AllocationCallbacks<'_>> {
        self.instance.cpu_allocation_callbacks()
    }

    /// Allocate GPU memory.
    pub fn allocate(&self, allocation_desc: &AllocationCreateDesc) -> GpuResult<Allocation> {
        if let Some(gpu_allocator) = &self.gpu_allocator {
            let mut gpu_allocator = gpu_allocator.lock();
            gpu_allocator
                .allocate(allocation_desc)
                .map_err(GpuError::from)
        } else {
            Err(GpuError::Other(
                "GPU allocator is not available".to_string(),
            ))
        }
    }

    /// Free GPU memory.
    pub fn free(&self, allocation: Allocation) {
        if let Some(gpu_allocator) = &self.gpu_allocator {
            let mut gpu_allocator = gpu_allocator.lock();
            if let Err(e) = gpu_allocator.free(allocation) {
                // Log error because free is called from Drop.
                log::error!("Failed to free GPU memory: {e:?}");
            }
        } else {
            log::error!("GPU allocator is not available");
        }
    }

    /// Get subgroup size (warp in terms of CUDA).
    pub fn subgroup_size(&self) -> usize {
        self.subgroup_size
    }

    pub fn instance(&self) -> Arc<Instance> {
        self.instance.clone()
    }

    pub fn vk_device(&self) -> &ash::Device {
        &self.vk_device
    }

    pub fn is_dynamic_subgroup_size(&self) -> bool {
        self.is_dynamic_subgroup_size
    }

    pub fn max_compute_work_group_count(&self) -> [usize; 3] {
        self.max_compute_work_group_count
    }

    pub fn max_buffer_size(&self) -> usize {
        self.max_buffer_size
    }

    /// Limit `maxComputeSharedMemorySize`, in bytes.
    pub fn max_compute_shared_memory_size(&self) -> usize {
        self.max_compute_shared_memory_size
    }

    /// Limit `maxMemoryAllocationSize` (Maintenance3), in bytes. Some drivers report
    /// `u64::MAX`: the largest buffer is `min(max_buffer_size(), max_memory_allocation_size())`.
    pub fn max_memory_allocation_size(&self) -> usize {
        self.max_memory_allocation_size
    }

    /// Limit `maxPerStageDescriptorStorageBuffers`, a count of buffers.
    pub fn max_per_stage_descriptor_storage_buffers(&self) -> usize {
        self.max_per_stage_descriptor_storage_buffers
    }

    /// Limit `maxDescriptorSetStorageBuffers`, a count of buffers: the most storage buffers of
    /// all the descriptor sets of a pipeline layout.
    pub fn max_descriptor_set_storage_buffers(&self) -> usize {
        self.max_descriptor_set_storage_buffers
    }

    /// Limit `maxComputeWorkGroupInvocations`, a count of invocations.
    pub fn max_compute_work_group_invocations(&self) -> usize {
        self.max_compute_work_group_invocations
    }

    /// Limit `maxComputeWorkGroupSize`, in invocations per dimension.
    pub fn max_compute_work_group_size(&self) -> [usize; 3] {
        self.max_compute_work_group_size
    }

    /// Limit `maxComputeWorkgroupSubgroups` (Vulkan 1.3), a count of subgroups. Where the
    /// subgroup size is dynamic, every pipeline requires `subgroup_size()`, and a workgroup may
    /// then hold at most `subgroup_size() * max_compute_workgroup_subgroups()` invocations.
    pub fn max_compute_workgroup_subgroups(&self) -> usize {
        self.max_compute_workgroup_subgroups
    }

    /// Memory budget of the largest device-local heap: from `VK_EXT_memory_budget` where the
    /// device lists it, else the size of the heap.
    pub fn memory_budget(&self) -> MemoryBudget {
        query_memory_budget(
            &self.instance,
            self.vk_physical_device,
            self.memory_budget_heap_index,
            self.memory_budget_support,
        )
    }

    pub fn has_half_precision(&self) -> bool {
        self.has_half_precision
    }

    /// Whether shaders can use `double`.
    pub fn has_double_precision(&self) -> bool {
        self.has_double_precision
    }

    /// Whether a pipeline can be built with [`crate::Subgroups::Full`].
    pub fn has_full_subgroups(&self) -> bool {
        self.has_full_subgroups
    }

    /// Whether shaders can use `GL_KHR_cooperative_matrix`. The supported matrix shapes and
    /// element types still have to be queried.
    pub fn has_cooperative_matrix(&self) -> bool {
        self.has_cooperative_matrix
    }

    /// Whether a subgroup multiplies two 16 x 16 cooperative matrices of half floats into an
    /// f32 one: the shape NVIDIA and AMD matrix hardware share.
    pub fn has_cooperative_matrix_f16(&self) -> bool {
        self.has_cooperative_matrix_f16
    }

    /// Whether a subgroup multiplies a 16 x 32 cooperative matrix of signed bytes by a
    /// 32 x 16 one into a 16 x 16 one of 32-bit integers, exactly.
    pub fn has_cooperative_matrix_i8(&self) -> bool {
        self.has_cooperative_matrix_i8
    }

    pub fn compute_queue(&self) -> &Queue {
        &self.compute_queues[self.queue_index % self.compute_queues.len()]
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    fn check_extensions_list(
        instance: &Instance,
        vk_physical_device: vk::PhysicalDevice,
        required_extensions: &[CString],
    ) -> GpuResult<()> {
        let available_extensions = unsafe {
            instance
                .vk_instance()
                .enumerate_device_extension_properties(vk_physical_device)?
        };

        for required_extension in required_extensions {
            let is_extension_available = available_extensions.iter().any(|extension| {
                let extension_name =
                    unsafe { std::ffi::CStr::from_ptr(extension.extension_name.as_ptr()) };
                extension_name == required_extension.as_c_str()
            });

            if !is_extension_available {
                return Err(GpuError::NotSupported(format!(
                    "Extension {required_extension:?} is not supported"
                )));
            }
        }

        Ok(())
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        self.gpu_allocator = None;
        unsafe {
            // For now, we don't need to wait for device idle.
            // It doesn't have timeout, so it can hang the application.
            // Moreover, we control all execution by Context and catch timeout.
            // It we have infinity loops in shader we leak this device and let it running intil OS stops it.
            // self.vk_device.device_wait_idle().unwrap();
            self.vk_device
                .destroy_device(self.cpu_allocation_callbacks());
        }
    }
}
