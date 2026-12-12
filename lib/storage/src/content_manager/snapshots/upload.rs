use collection::common::file_utils::move_file;
use collection::operations::snapshot_ops::SnapshotPriority;
use collection::operations::verification::new_unchecked_verification_pass;
use common::ambient::AmbientFutureExt;
use common::tempfile_ext::MaybeTempPath;
use shard::snapshots::snapshot_data::SnapshotData;
use tempfile::TempPath;

use crate::content_manager::snapshots::recover::recover_from_snapshot_data;
use crate::dispatcher::Dispatcher;
use crate::rbac::{AccessRequirements, Auth};
use crate::{StorageError, TableOfContent};

/// Recover a collection from an uploaded snapshot, then store the upload as a snapshot of that
/// collection.
///
/// The upload is recovered from where it was received, a temporary directory that is cleared at
/// startup. It is moved into the collection's snapshots directory only after a successful
/// recovery. If recovery fails, the upload is deleted and existing snapshots stay untouched.
///
/// # Cancel safety
///
/// This method is cancel safe.
pub async fn do_recover_from_uploaded_snapshot(
    dispatcher: &Dispatcher,
    collection_name: &str,
    upload: TempPath,
    snapshot_name: String,
    priority: Option<SnapshotPriority>,
    auth: Auth,
) -> Result<bool, StorageError> {
    let multipass =
        auth.check_global_access(AccessRequirements::new().manage(), "recover_from_snapshot")?;

    let dispatcher = dispatcher.clone();
    let collection_pass = multipass.issue_pass(collection_name).into_static();

    let toc = dispatcher
        .toc(&auth, &new_unchecked_verification_pass())
        .clone();

    let res = toc
        .general_runtime_handle()
        .spawn(
            async move {
                let toc = dispatcher.toc(&auth, &new_unchecked_verification_pass());

                // Measure this scope for metrics/telemetry.
                // (This must be a named variable so it doesn't get dropped prematurely!)
                let _measure_guard = toc
                    .snapshot_telemetry_collector(collection_pass.name())
                    .running_snapshot_recovery
                    .measure_scope();

                // Recover from the upload in place, we still own it and delete it on failure
                let snapshot_data =
                    SnapshotData::Packed(MaybeTempPath::Persistent(upload.to_path_buf()));
                let recovered = recover_from_snapshot_data(
                    &dispatcher,
                    &auth,
                    &collection_pass,
                    snapshot_data,
                    priority,
                )
                .await?;

                // The collection is recovered at this point, don't report failure if keeping the
                // snapshot file fails
                if let Err(err) =
                    store_uploaded_snapshot(toc, collection_pass.name(), upload, &snapshot_name)
                        .await
                {
                    log::warn!(
                        "Recovered collection {collection_pass} from uploaded snapshot, but failed to store the snapshot: {err}",
                    );
                }

                Ok::<_, StorageError>(recovered)
            }
            .in_current_ambient(),
        )
        .await??;

    Ok(res)
}

/// Move a recovered upload into the collection's snapshots directory.
///
/// A snapshot with the same name is overwritten.
async fn store_uploaded_snapshot(
    toc: &TableOfContent,
    collection_name: &str,
    upload: TempPath,
    snapshot_name: &str,
) -> Result<(), StorageError> {
    let snapshots_path = toc.create_snapshots_path(collection_name).await?;
    let snapshot_path = snapshots_path.join(snapshot_name);

    if snapshot_path.exists() {
        log::warn!(
            "Overwriting snapshot {snapshot_name} of collection {collection_name} with uploaded snapshot",
        );
    }

    move_file(&upload, &snapshot_path).await?;

    Ok(())
}
