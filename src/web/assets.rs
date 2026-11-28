//! 静态资源：用 rust-embed 把 `static/` 编进二进制，不依赖运行时文件与外部 CDN。

use axum::{
    extract::Path,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use rust_embed::RustEmbed;

/// 嵌入 `static/` 目录。
#[derive(RustEmbed)]
#[folder = "static/"]
struct Assets;

/// 处理 `/static/*path` 请求。
pub async fn serve(Path(path): Path<String>) -> Response {
    let Some(file) = Assets::get(&path) else {
        return (StatusCode::NOT_FOUND, "静态资源不存在").into_response();
    };
    let mime = mime_guess::from_path(&path).first_or_octet_stream();
    (
        [
            (header::CONTENT_TYPE, mime.as_ref()),
            (header::CACHE_CONTROL, "public, max-age=300"),
        ],
        file.data.into_owned(),
    )
        .into_response()
}
