use std::fmt::Write as _;

use crate::operations::types::CollectionError;

/// Build the error for a read that didn't get enough successful results from the replicas.
///
/// If every replica that failed timed out, the read as a whole timed out: the result stays a
/// [`CollectionError::Timeout`], so the client gets a timeout (HTTP 408, gRPC `DeadlineExceeded`)
/// rather than an internal error. Any other failure, or a mix, is a service error.
pub(super) fn read_operations_error(
    successful_count: usize,
    mut errors: Vec<CollectionError>,
) -> CollectionError {
    let all_timeouts = !errors.is_empty() && errors.iter().all(is_timeout);

    // A single timeout is reported as is, with its own description
    if all_timeouts && errors.len() == 1 {
        return errors.pop().expect("errors has exactly one element");
    }

    let errors_count = errors.len();
    let operations_count = successful_count + errors_count;
    let errors_separator = if errors.is_empty() { "" } else { ":" };

    let mut description =
        format!("{errors_count} of {operations_count} read operations failed{errors_separator}");
    for error in &errors {
        write!(&mut description, "\n  {error}").expect("writing into String always succeeds");
    }

    if all_timeouts {
        CollectionError::Timeout { description }
    } else {
        CollectionError::service_error(description)
    }
}

fn is_timeout(error: &CollectionError) -> bool {
    let CollectionError::Timeout { description: _ } = error else {
        return false;
    };
    true
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn timeout() -> CollectionError {
        CollectionError::timeout(Duration::from_secs(1), "Search")
    }

    #[test]
    fn test_single_timeout_is_kept() {
        let error = read_operations_error(0, vec![timeout()]);
        let CollectionError::Timeout { description } = error else {
            panic!("expected a timeout, got {error:?}");
        };
        assert_eq!(description, "Operation 'Search' timed out after 1s");
    }

    #[test]
    fn test_all_timeouts_are_a_timeout() {
        // Also with some successes, e.g. `read_consistency=all` where one replica answered
        for successful_count in [0, 1] {
            let error = read_operations_error(successful_count, vec![timeout(), timeout()]);
            let CollectionError::Timeout { description } = error else {
                panic!("expected a timeout, got {error:?}");
            };
            let operations_count = successful_count + 2;
            assert!(
                description
                    .starts_with(&format!("2 of {operations_count} read operations failed:")),
                "{description}",
            );
        }
    }

    #[test]
    fn test_other_errors_are_a_service_error() {
        let cases = [
            vec![CollectionError::service_error("peer crashed")],
            vec![timeout(), CollectionError::service_error("peer crashed")],
            vec![CollectionError::cancelled("cancelled")],
            vec![],
        ];

        for errors in cases {
            let error = read_operations_error(0, errors);
            assert!(
                is_service_error(&error),
                "expected a service error, got {error:?}",
            );
        }
    }

    fn is_service_error(error: &CollectionError) -> bool {
        let CollectionError::ServiceError {
            error: _,
            backtrace: _,
        } = error
        else {
            return false;
        };
        true
    }
}
