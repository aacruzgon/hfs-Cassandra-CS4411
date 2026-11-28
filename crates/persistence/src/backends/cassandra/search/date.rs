//! Date search (roadmap 6b, #132, Diya).
//!
//! A stub of the interface PR (#128, ADR-anastasiabryz-0001): `compile`
//! refuses every parameter until its issue fills it in. The module turns one
//! [`SearchParameter`], with all its comma values, into a [`ParamPlan`].

use super::{CompileCtx, ParamPlan};
use crate::backends::cassandra::errors::unsupported;
use crate::error::StorageResult;
use crate::types::SearchParameter;

/// Compiles one parameter into its plan.
pub(crate) fn compile(
    _param: &SearchParameter,
    _ctx: &CompileCtx<'_>,
) -> StorageResult<Box<dyn ParamPlan>> {
    Err(unsupported("date search (#132)"))
}
