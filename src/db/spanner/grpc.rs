//! Spanner over gRPC, for a server that serves no REST: Spanner Omni.
//!
//! The REST path's JSON is kept whole. Each call is named by the REST path the
//! driver already builds, mapped to the RPC that carries it, and its body
//! converted to and from protobuf by Spanner's own descriptors: proto3's JSON
//! mapping is the REST API's, so nothing above [`super::Connection::json`]
//! and [`super::Connection::stream`] knows which transport ran. Plaintext
//! HTTP/2, because the profile's address says `grpc://`.
//!
//! tokio stays inside: a runtime of its own, blocked on by the calling thread,
//! waiting in ticks so the thread's [`Watch`] can end a call as it ends a
//! REST read.

use std::error::Error;
use std::fmt::Display;
use std::future::Future;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use h2::RecvStream;
use h2::client::SendRequest;
use http::HeaderMap;
use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, MethodDescriptor};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::runtime::{Handle, Runtime};

use super::super::clickhouse::http::{Stop, Watch};
use super::{Refused, error_of, lock};
use crate::db::{DbError, plain_error};

/// Compiled from googleapis by `dev/spanner/descriptors.sh`.
static DESCRIPTORS: &[u8] = include_bytes!("googleapis.binpb");

fn pool() -> &'static DescriptorPool {
    static POOL: OnceLock<DescriptorPool> = OnceLock::new();
    POOL.get_or_init(|| {
        DescriptorPool::decode(DESCRIPTORS).expect("the committed descriptors decode")
    })
}

/// An RPC, `package.Service/Method`, as the descriptors define it.
fn rpc_descriptor(rpc: &str) -> Option<MethodDescriptor> {
    let (service, name) = rpc.rsplit_once('/')?;
    pool()
        .get_service_by_name(service)?
        .methods()
        .find(|method| method.name() == name)
}

/// Each REST call the driver makes, by its HTTP method and the end of its
/// path: the RPC that carries it, and the request field the rest of the path
/// fills. The first match wins, so an operation's bare name comes last.
const CALLS: &[(&str, &str, &str, &str)] = &[
    (
        "POST",
        "/sessions",
        "google.spanner.v1.Spanner/CreateSession",
        "database",
    ),
    (
        "POST",
        ":executeStreamingSql",
        "google.spanner.v1.Spanner/ExecuteStreamingSql",
        "session",
    ),
    (
        "POST",
        ":executeBatchDml",
        "google.spanner.v1.Spanner/ExecuteBatchDml",
        "session",
    ),
    (
        "POST",
        ":commit",
        "google.spanner.v1.Spanner/Commit",
        "session",
    ),
    (
        "POST",
        ":rollback",
        "google.spanner.v1.Spanner/Rollback",
        "session",
    ),
    (
        "PATCH",
        "/ddl",
        "google.spanner.admin.database.v1.DatabaseAdmin/UpdateDatabaseDdl",
        "database",
    ),
    (
        "GET",
        "/ddl",
        "google.spanner.admin.database.v1.DatabaseAdmin/GetDatabaseDdl",
        "database",
    ),
    (
        "GET",
        "/databases",
        "google.spanner.admin.database.v1.DatabaseAdmin/ListDatabases",
        "parent",
    ),
    (
        "POST",
        ":cancel",
        "google.longrunning.Operations/CancelOperation",
        "name",
    ),
    (
        "GET",
        "",
        "google.longrunning.Operations/GetOperation",
        "name",
    ),
];

/// The RPC a REST call maps to, and its request in that RPC's JSON: the body,
/// the path's resource in its field, and the query's pairs beside them.
fn rpc(method: &str, path: &str, body: Option<&Value>) -> Option<(&'static str, Value)> {
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    let (_, suffix, rpc, field) = CALLS
        .iter()
        .find(|(verb, suffix, ..)| *verb == method && path.ends_with(suffix))?;
    let mut request = body.cloned().unwrap_or_else(|| json!({}));
    request[*field] = json!(&path[..path.len() - suffix.len()]);
    for (name, value) in query.split('&').filter_map(|pair| pair.split_once('=')) {
        request[name] = json!(value);
    }
    Some((rpc, request))
}

/// One HTTP/2 connection to `authority`, opened on first use and again after
/// it drops.
pub(super) struct Grpc {
    authority: String,
    runtime: Runtime,
    sender: Mutex<Option<SendRequest<Bytes>>>,
}

impl Grpc {
    pub(super) fn new(authority: &str) -> Result<Self, DbError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("dbdelve-spanner")
            .enable_all()
            .build()
            .map_err(|error| plain_error(format!("Could not start the connection: {error}")))?;
        Ok(Self {
            authority: authority.to_string(),
            runtime,
            sender: Mutex::default(),
        })
    }

    /// One REST call made as its RPC, answered by its one message.
    pub(super) fn unary(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
        limit: Option<Duration>,
    ) -> Result<Value, Refused> {
        let mut stream = self.stream(method, path, body, limit, None)?;
        let mut answer = None;
        while let Some(message) = stream.next()? {
            answer = Some(message);
        }
        answer.ok_or_else(|| {
            plain_error(format!(
                "Spanner at {} answered with nothing.",
                self.authority
            ))
            .into()
        })
    }

    /// One REST call made as its RPC, its messages read as they arrive. A
    /// failure the server sends is read with `sql` for its position.
    pub(super) fn stream(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
        limit: Option<Duration>,
        sql: Option<&str>,
    ) -> Result<Stream, Refused> {
        let (rpc, request) = rpc(method, path, body)
            .ok_or_else(|| plain_error(format!("No RPC carries {method} {path}.")))?;
        let descriptor = rpc_descriptor(rpc).expect("every RPC is in the committed descriptors");
        let message =
            DynamicMessage::deserialize(descriptor.input(), request).map_err(|error| {
                plain_error(format!(
                    "The request for {rpc} was not understood: {error}."
                ))
            })?;
        let length = message.encoded_len();
        let mut frame = BytesMut::with_capacity(5 + length);
        frame.put_u8(0);
        frame.put_u32(
            u32::try_from(length)
                .map_err(|_| plain_error("The request is too large for gRPC.".into()))?,
        );
        message
            .encode(&mut frame)
            .expect("a buffer sized to the message holds it");
        let request = http::Request::post(format!("http://{}/{rpc}", self.authority))
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(())
            .map_err(|error| {
                plain_error(format!("The request for {rpc} was not made: {error}."))
            })?;
        let response = wait_on(self.runtime.handle(), limit, async {
            let mut sender = self.ready().await?;
            let (response, mut send) = sender.send_request(request, false)?;
            send.send_data(frame.freeze(), true)?;
            Ok::<_, Failure>(response.await?)
        })?
        .map_err(|error| unreached("Spanner at {} was not reached", &self.authority, error))?;
        if response.status() != http::StatusCode::OK {
            return Err(plain_error(format!(
                "Spanner at {} answered HTTP {} to a gRPC call.",
                self.authority,
                response.status().as_u16()
            ))
            .into());
        }
        // A failure before any message comes as headers alone.
        let status = status(response.headers(), sql);
        Ok(Stream {
            runtime: self.runtime.handle().clone(),
            authority: self.authority.clone(),
            output: descriptor.output(),
            limit,
            body: response.into_body(),
            buffer: BytesMut::new(),
            status,
            sql: sql.map(str::to_string),
            ended: false,
        })
    }

    /// The connection, ready for a request: the one open, or a new one when
    /// it has dropped.
    async fn ready(&self) -> Result<SendRequest<Bytes>, Failure> {
        let open = lock(&self.sender).clone();
        if let Some(sender) = open
            && let Ok(sender) = sender.ready().await
        {
            return Ok(sender);
        }
        let socket = TcpStream::connect(&self.authority).await?;
        socket.set_nodelay(true)?;
        // hyper's windows: h2's own 64 KiB holds a large read to a window
        // per round trip.
        let (sender, connection) = h2::client::Builder::new()
            .initial_window_size(2 << 20)
            .initial_connection_window_size(5 << 20)
            .handshake(socket)
            .await?;
        tokio::spawn(connection);
        *lock(&self.sender) = Some(sender.clone());
        Ok(sender.ready().await?)
    }
}

type Failure = Box<dyn Error + Send + Sync>;

/// `what`, with the authority in its `{}`, failed with `error`.
fn unreached(what: &str, authority: &str, error: impl Display) -> Refused {
    Refused::unanswered(plain_error(format!(
        "{}: {error}.",
        what.replace("{}", authority)
    )))
}

/// One call's answer, a message at a time.
pub(super) struct Stream {
    runtime: Handle,
    authority: String,
    output: MessageDescriptor,
    limit: Option<Duration>,
    body: RecvStream,
    buffer: BytesMut,
    /// The call's outcome, once headers or trailers have said it.
    status: Option<Result<(), Refused>>,
    /// What a failure's position is read against.
    sql: Option<String>,
    ended: bool,
}

impl Stream {
    /// The next message as JSON, `None` once the call ended well.
    pub(super) fn next(&mut self) -> Result<Option<Value>, Refused> {
        loop {
            if let Some(message) = self.message()? {
                return Ok(Some(message));
            }
            if self.ended {
                if !self.buffer.is_empty() {
                    return Err(Refused::unanswered(plain_error(super::CUT_OFF.into())));
                }
                return match self.status.take() {
                    Some(Err(refused)) => Err(refused),
                    Some(Ok(())) => Ok(None),
                    None => Err(Refused::unanswered(plain_error(super::CUT_OFF.into()))),
                };
            }
            match wait_on(&self.runtime, self.limit, self.body.data())? {
                Some(Ok(chunk)) => {
                    let _ = self.body.flow_control().release_capacity(chunk.len());
                    self.buffer.extend_from_slice(&chunk);
                }
                Some(Err(error)) => return Err(self.unread(error)),
                None => {
                    self.ended = true;
                    let trailers = wait_on(&self.runtime, self.limit, self.body.trailers())?
                        .map_err(|error| self.unread(error))?;
                    if let Some(trailers) = trailers {
                        self.status = status(&trailers, self.sql.as_deref()).or(self.status.take());
                    }
                }
            }
        }
    }

    /// A whole message off the front of the buffer, if one has arrived.
    fn message(&mut self) -> Result<Option<Value>, Refused> {
        let Some(header) = self.buffer.get(..5) else {
            return Ok(None);
        };
        if header[0] != 0 {
            return Err(plain_error(
                "Spanner compressed a message, which nobody asked it to.".into(),
            )
            .into());
        }
        let length = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
        if self.buffer.len() < 5 + length {
            return Ok(None);
        }
        self.buffer.advance(5);
        let bytes = self.buffer.split_to(length);
        let understood = |error: &dyn Display| {
            Refused::from(plain_error(format!(
                "A message from Spanner was not understood: {error}."
            )))
        };
        let message = DynamicMessage::decode(self.output.clone(), bytes)
            .map_err(|error| understood(&error))?;
        serde_json::to_value(&message)
            .map(Some)
            .map_err(|error| understood(&error))
    }

    fn unread(&self, error: h2::Error) -> Refused {
        unreached(
            "The answer from Spanner at {} was not read whole",
            &self.authority,
            error,
        )
    }
}

/// A call's outcome as `grpc-status` says it, a failure read the way REST's
/// error body is. `None` where the headers say nothing yet.
fn status(headers: &HeaderMap, sql: Option<&str>) -> Option<Result<(), Refused>> {
    let code: i64 = headers.get("grpc-status")?.to_str().ok()?.parse().ok()?;
    if code == 0 {
        return Some(Ok(()));
    }
    let message = headers
        .get("grpc-message")
        .and_then(|message| message.to_str().ok())
        .map(|message| percent_encoding::percent_decode_str(message).decode_utf8_lossy())
        .unwrap_or_default();
    let message = match message.is_empty() {
        true => format!("Spanner stopped the call with status {code} and said nothing more."),
        false => message.into_owned(),
    };
    error_of(&json!({"code": code, "message": message}), sql).map(Err)
}

/// `future` on `runtime`, looked at between waits as a REST read is by
/// [`Watch::check`], and ended by the thread's watch or once it has taken
/// `limit`. What stopped it is the watch's to say, as
/// [`super::Connection::cancelled`] reads it.
fn wait_on<T>(
    runtime: &Handle,
    limit: Option<Duration>,
    future: impl Future<Output = T>,
) -> Result<T, Refused> {
    let watch = Watch::current();
    let started = Instant::now();
    let too_long = || Refused::unanswered(plain_error("Spanner took too long to answer.".into()));
    runtime.block_on(async {
        tokio::pin!(future);
        loop {
            let left = limit.map(|limit| limit.saturating_sub(started.elapsed()));
            // With no watch to look at, only the limit ends the wait.
            let tick = match watch.as_ref().map(|watch| watch.check(started)) {
                Some(Err(Stop::Aborted)) => return Err(plain_error(super::CANCELLED.into()).into()),
                Some(Err(Stop::Idle)) => return Err(too_long()),
                Some(Ok(tick)) => tick,
                None => left.unwrap_or(Duration::from_secs(3600)),
            };
            if left == Some(Duration::ZERO) {
                return Err(too_long());
            }
            tokio::select! {
                output = &mut future => return Ok(output),
                () = tokio::time::sleep(left.map_or(tick, |left| left.min(tick))) => {}
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_rest_call_maps_to_its_rpc_with_the_path_in_its_field() {
        let session = "projects/p/instances/i/databases/d/sessions/s";
        let operation = "projects/p/instances/i/databases/d/operations/o";
        for (method, path, body, rpc_name, request) in [
            (
                "POST",
                "projects/p/instances/i/databases/d/sessions".to_string(),
                Some(json!({"session": {"multiplexed": true}})),
                "google.spanner.v1.Spanner/CreateSession",
                json!({"database": "projects/p/instances/i/databases/d", "session": {"multiplexed": true}}),
            ),
            (
                "POST",
                format!("{session}:commit"),
                Some(json!({"transactionId": "AQ=="})),
                "google.spanner.v1.Spanner/Commit",
                json!({"session": session, "transactionId": "AQ=="}),
            ),
            (
                "GET",
                "projects/p/instances/i/databases?pageToken=t".to_string(),
                None,
                "google.spanner.admin.database.v1.DatabaseAdmin/ListDatabases",
                json!({"parent": "projects/p/instances/i", "pageToken": "t"}),
            ),
            (
                "GET",
                "projects/p/instances/i/databases/d/ddl".to_string(),
                None,
                "google.spanner.admin.database.v1.DatabaseAdmin/GetDatabaseDdl",
                json!({"database": "projects/p/instances/i/databases/d"}),
            ),
            (
                "POST",
                format!("{operation}:cancel"),
                Some(json!({})),
                "google.longrunning.Operations/CancelOperation",
                json!({"name": operation}),
            ),
            (
                "GET",
                operation.to_string(),
                None,
                "google.longrunning.Operations/GetOperation",
                json!({"name": operation}),
            ),
        ] {
            assert_eq!(
                rpc(method, &path, body.as_ref()),
                Some((rpc_name, request)),
                "{method} {path}"
            );
        }
    }

    /// Every RPC is in the descriptors, and a request in REST's JSON goes to
    /// protobuf and back unchanged, a transaction id's bytes included.
    #[test]
    fn a_request_crosses_into_protobuf_and_back_as_the_same_json() {
        for (_, _, rpc, _) in CALLS {
            assert!(rpc_descriptor(rpc).is_some(), "{rpc}");
        }
        let commit = pool()
            .get_message_by_name("google.spanner.v1.CommitRequest")
            .unwrap();
        let request = json!({
            "session": "s",
            "transactionId": "AQID",
            "precommitToken": {"precommitToken": "BA==", "seqNum": 3},
        });
        let message = DynamicMessage::deserialize(commit.clone(), request.clone()).unwrap();
        let decoded = DynamicMessage::decode(commit, message.encode_to_vec().as_slice()).unwrap();
        assert_eq!(serde_json::to_value(&decoded).unwrap(), request);
    }

    #[test]
    fn a_status_reads_as_rests_error_body_does() {
        let mut headers = HeaderMap::new();
        headers.insert("grpc-status", "10".parse().unwrap());
        headers.insert(
            "grpc-message",
            "Transaction%20was%20aborted.".parse().unwrap(),
        );
        let Some(Err(refused)) = status(&headers, None) else {
            panic!("a failure");
        };
        assert!(refused.aborted());
        assert_eq!(refused.error.message, "Transaction was aborted.");
        headers.insert("grpc-status", "0".parse().unwrap());
        assert!(matches!(status(&headers, None), Some(Ok(()))));
        assert!(status(&HeaderMap::new(), None).is_none());
    }
}
