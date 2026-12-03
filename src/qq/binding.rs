//! 官方扫码绑定协议；管理状态由 WebUI 持有。

pub(super) use super::http::create_bind_task_at;
pub use super::http::{BindPoll, BindTask, BoundCredentials, create_bind_task};
