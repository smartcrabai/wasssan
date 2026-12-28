use std::io::{self, ErrorKind};

use axum::body::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(crate) const BODY_LIMIT: usize = 1024 * 1024;
pub(crate) const READY: u8 = 1;
pub(crate) const GET: u8 = 1;
pub(crate) const POST: u8 = 2;

pub(crate) async fn read_body(input: &mut (impl AsyncRead + Unpin)) -> io::Result<Bytes> {
    let len = input.read_u32().await? as usize;
    if len > BODY_LIMIT {
        return Err(ErrorKind::InvalidData.into());
    }
    let mut bytes = vec![0; len];
    input.read_exact(&mut bytes).await?;
    Ok(bytes.into())
}

pub(crate) async fn write_body(
    output: &mut (impl AsyncWrite + Unpin),
    body: &[u8],
) -> io::Result<()> {
    if body.len() > BODY_LIMIT {
        return Err(ErrorKind::InvalidData.into());
    }
    let len = u32::try_from(body.len()).map_err(|_| ErrorKind::InvalidData)?;
    output.write_u32(len).await?;
    output.write_all(body).await?;
    output.flush().await
}
