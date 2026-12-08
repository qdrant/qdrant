use ash::vk;

use crate::*;

// The budget is about the largest device-local heap, and at most its size.
#[test]
fn memory_budget_is_of_the_largest_device_local_heap() {
    let instance = crate::GPU_TEST_INSTANCE.clone();
    let physical_device = &instance.physical_devices()[0];
    let device = Device::new(instance.clone(), physical_device).unwrap();
    let memory_properties = unsafe {
        instance
            .vk_instance()
            .get_physical_device_memory_properties(physical_device.vk_physical_device)
    };
    let largest_device_local = memory_properties
        .memory_heaps_as_slice()
        .iter()
        .filter(|heap| heap.flags.contains(vk::MemoryHeapFlags::DEVICE_LOCAL))
        .map(|heap| heap.size)
        .max()
        .expect("Vulkan requires a device-local heap");

    let budget = device.memory_budget();
    assert_eq!(budget.heap_size_bytes(), largest_device_local);
    assert!(budget.available_bytes() <= budget.budget_bytes());
    assert!(budget.budget_bytes() <= budget.heap_size_bytes());
}
