// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Tenant ID validation.

use crate::{Error, Result};

/// Longest accepted tenant ID in bytes.
pub const MAX_TENANT_ID_LEN: usize = 150;

/// Checks that `tenant_id` can name a tenant.
///
/// Tenant IDs become directory names on local disk and path segments on object storage, so only
/// ASCII letters, digits, `-`, `_`, and `.` are allowed, and `.` and `..` are rejected. That is a
/// subset of what Cortex and Mimir accept, which also allow `!*'()`.
pub fn validate_tenant_id(tenant_id: &str) -> Result<()> {
    let id = tenant_id;
    let reason = if id.is_empty() {
        "must not be empty"
    } else if id.len() > MAX_TENANT_ID_LEN {
        "must be at most 150 bytes long"
    } else if id == "." || id == ".." {
        "must not be `.` or `..`"
    } else if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        "may only contain ASCII letters, digits, `-`, `_`, and `.`"
    } else {
        return Ok(());
    };
    Err(Error::InvalidTenant {
        tenant_id: id.to_owned(),
        reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_safe_ids() {
        for id in [
            "anonymous",
            "team-a",
            "a_b.c",
            "0",
            &"x".repeat(MAX_TENANT_ID_LEN),
        ] {
            assert!(validate_tenant_id(id).is_ok(), "{id:?}");
        }
    }

    #[test]
    fn rejects_unsafe_ids() {
        let long = "x".repeat(MAX_TENANT_ID_LEN + 1);
        for id in ["", ".", "..", "a/b", "a\\b", "a b", "tenant=a", "ü", &long] {
            assert!(
                matches!(validate_tenant_id(id), Err(Error::InvalidTenant { .. })),
                "{id:?}"
            );
        }
    }
}
