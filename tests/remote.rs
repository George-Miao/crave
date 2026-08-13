#![cfg(feature = "remote")]
#![allow(clippy::unwrap_used)]

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    future::{Future, poll_fn},
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    pin::pin,
    rc::Rc,
    sync::atomic::{AtomicU64, Ordering},
    task::{Poll, Waker},
    time::{Duration, Instant},
};

use compio::{
    io::framed::Framed,
    net::TcpStream,
    time::{sleep, timeout},
};
use crave::{
    Commit, Db, Options, SessionOptions, TxnOptions,
    document::{
        Command, CreateCollection, CreateIndex, DeleteOne, Document, DocumentDatabase,
        DropCollection, Filter, Find, FindOptions, Get, IndexDefinition, IndexField, IndexState,
        InsertOne, ListIndexes, Projection, Reply, Session, Sort, SortField, Update, UpdateOne,
        Value,
    },
    remote::{
        client::{ClientConfig, DocumentClient},
        document_protocol::{
            DOCUMENT_PAYLOAD_VERSION, DocumentRequest, DocumentResponse, DocumentWireCodec,
            ErrorCode,
        },
        protocol::{
            FrameHeader, HelloRequest, HelloResponse, Magic, Opcode, PROTOCOL_VERSION, Status,
            capability,
        },
        server::{CraveCodec, CraveFramer, Server, ServerConfig, ServerError, WireFrame},
    },
};
use deku::prelude::{DekuContainerRead, DekuContainerWrite};
use futures_util::{Sink, SinkExt, Stream, StreamExt};

static NEXT_TEST_DIR: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        let serial = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "crave_remote_{}_{}_{}",
            std::process::id(),
            serial,
            name,
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, Default)]
struct Stop {
    requested: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

impl Stop {
    async fn wait(&self) {
        poll_fn(|cx| {
            if self.requested.get() {
                return Poll::Ready(());
            }
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    fn request(&self) {
        self.requested.set(true);
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }
}

async fn join<A, B>(a: A, b: B) -> (A::Output, B::Output)
where
    A: Future,
    B: Future,
{
    let mut a = pin!(a);
    let mut b = pin!(b);
    let mut a_output = None;
    let mut b_output = None;

    poll_fn(|cx| {
        if a_output.is_none()
            && let Poll::Ready(output) = a.as_mut().poll(cx)
        {
            a_output = Some(output);
        }
        if b_output.is_none()
            && let Poll::Ready(output) = b.as_mut().poll(cx)
        {
            b_output = Some(output);
        }

        match (a_output.take(), b_output.take()) {
            (Some(a), Some(b)) => Poll::Ready((a, b)),
            (a, b) => {
                a_output = a;
                b_output = b;
                Poll::Pending
            }
        }
    })
    .await
}

fn reserve_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    listener.local_addr().unwrap()
}

async fn run_server<R, F, Fut>(server: &Server, addr: SocketAddr, test: F) -> R
where
    F: FnOnce(SocketAddr) -> Fut,
    Fut: Future<Output = R>,
{
    let stop = Rc::new(Stop::default());
    let server_stop = stop.clone();
    let test_stop = stop.clone();
    let (server_result, output) = join(server.run_until(server_stop.wait()), async move {
        let output = test(addr).await;
        test_stop.request();
        output
    })
    .await;
    server_result.unwrap();
    output
}

async fn connect(addr: SocketAddr) -> DocumentClient {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match DocumentClient::connect(ClientConfig::new(addr)).await {
            Ok(client) => return client,
            Err(error) if Instant::now() < deadline => {
                let _ = error;
                sleep(Duration::from_millis(1)).await;
            }
            Err(error) => panic!("server did not become ready: {error}"),
        }
    }
}

async fn raw_connect(
    addr: SocketAddr,
) -> impl Sink<WireFrame, Error = ServerError> + Stream<Item = Result<WireFrame, ServerError>> + Unpin
{
    let deadline = Instant::now() + Duration::from_secs(5);
    let stream = loop {
        match TcpStream::connect(&addr).await {
            Ok(stream) => break stream,
            Err(error) if Instant::now() < deadline => {
                let _ = error;
                sleep(Duration::from_millis(1)).await;
            }
            Err(error) => panic!("server did not become ready: {error}"),
        }
    };
    Framed::symmetric(CraveCodec, CraveFramer).with_duplex(stream)
}

fn frame(opcode: Opcode, request_id: u32, body: Vec<u8>) -> WireFrame {
    WireFrame {
        header: FrameHeader {
            magic: Magic::Request,
            flags: 0,
            opcode,
            status: Status::Ok,
            body_length: u32::try_from(body.len()).unwrap(),
            request_id,
            key_length: 0,
            reserved: 0,
        },
        body,
    }
}

fn hello_frame(request_id: u32, version: u8) -> WireFrame {
    let body = HelloRequest {
        protocol_version: version,
        client_name_len: 0,
        client_name: Vec::new(),
    }
    .to_bytes()
    .unwrap();
    frame(Opcode::Hello, request_id, body)
}

fn document_frame(request_id: u32, request: &DocumentRequest) -> WireFrame {
    let body = DocumentWireCodec::encode_request(request).unwrap();
    frame(request.opcode(), request_id, body)
}

fn cancel_frame(request_id: u32, target: u32) -> WireFrame {
    frame(Opcode::Cancel, request_id, target.to_be_bytes().to_vec())
}

async fn exchange<T>(wire: &mut T, request: WireFrame) -> WireFrame
where
    T: Sink<WireFrame, Error = ServerError> + Stream<Item = Result<WireFrame, ServerError>> + Unpin,
{
    wire.send(request).await.unwrap();
    timeout(Duration::from_secs(5), wire.next())
        .await
        .expect("response deadline elapsed")
        .expect("server closed before responding")
        .unwrap()
}

async fn raw_hello<T>(wire: &mut T, request_id: u32) -> HelloResponse
where
    T: Sink<WireFrame, Error = ServerError> + Stream<Item = Result<WireFrame, ServerError>> + Unpin,
{
    let response = exchange(wire, hello_frame(request_id, PROTOCOL_VERSION)).await;
    assert_eq!(response.header.request_id, request_id);
    assert_eq!(response.header.opcode, Opcode::Hello);
    assert_eq!(response.header.status, Status::Ok);
    let ((rest, offset), hello) = HelloResponse::from_bytes((&response.body, 0)).unwrap();
    assert!(rest.is_empty());
    assert_eq!(offset, 0);
    hello
}

async fn raw_document<T>(
    wire: &mut T,
    request_id: u32,
    request: &DocumentRequest,
) -> DocumentResponse
where
    T: Sink<WireFrame, Error = ServerError> + Stream<Item = Result<WireFrame, ServerError>> + Unpin,
{
    let response = exchange(wire, document_frame(request_id, request)).await;
    assert_eq!(response.header.request_id, request_id);
    assert_eq!(response.header.opcode, request.opcode());
    assert_eq!(response.header.status, Status::Ok);
    DocumentWireCodec::decode_response(response.header.opcode, &response.body).unwrap()
}

fn assert_wire_error(response: &WireFrame, status: Status, code: ErrorCode, retryable: bool) {
    assert_eq!(response.header.status, status);
    let error = DocumentWireCodec::decode_error(&response.body).unwrap();
    assert_eq!(error.code(), code);
    assert_eq!(error.is_retryable(), retryable);
    assert!(!error.message().is_empty());
}

fn doc(id: i64, name: &str, group: &str, score: i64) -> Document {
    Document::from_fields([
        ("_id".into(), Value::Int(id)),
        ("group".into(), Value::String(group.into())),
        ("name".into(), Value::String(name.into())),
        ("score".into(), Value::Int(score)),
    ])
    .unwrap()
}

fn fixture_commands() -> Vec<Command> {
    let projection = Projection::new([("_id", false), ("name", true), ("score", true)]).unwrap();
    let sort = Sort::new([SortField::descending("score").unwrap()]).unwrap();
    let find_options = FindOptions::new()
        .with_projection(projection)
        .with_sort(sort)
        .with_limit(2)
        .unwrap();
    let find = Find::new(
        "items",
        Filter::and([
            Filter::gte("score", Value::Int(15)).unwrap(),
            Filter::exists("group", true).unwrap(),
        ]),
    )
    .unwrap()
    .with_options(find_options);
    let index = IndexDefinition::new(
        "by_group_score",
        [
            IndexField::ascending("group").unwrap(),
            IndexField::descending("score").unwrap(),
        ],
    )
    .unwrap();
    let indexed_find = Find::new(
        "items",
        Filter::and([
            Filter::eq("group", Value::String("x".into())).unwrap(),
            Filter::gte("score", Value::Int(0)).unwrap(),
        ]),
    )
    .unwrap()
    .with_options(
        FindOptions::new().with_sort(
            Sort::new([
                SortField::ascending("group").unwrap(),
                SortField::descending("score").unwrap(),
            ])
            .unwrap(),
        ),
    );
    let update = Update::new().increment("score", Value::Int(5)).unwrap();
    let final_sort = Sort::new([SortField::ascending("score").unwrap()]).unwrap();
    let final_find = Find::new("items", Filter::all())
        .unwrap()
        .with_options(FindOptions::new().with_sort(final_sort));

    vec![
        CreateCollection::new("items").unwrap().into(),
        CreateCollection::new("discard").unwrap().into(),
        DropCollection::new("discard").unwrap().into(),
        InsertOne::new("items", doc(1, "alpha", "x", 30))
            .unwrap()
            .into(),
        InsertOne::new("items", doc(2, "beta", "x", 20))
            .unwrap()
            .into(),
        InsertOne::new("items", doc(3, "gamma", "y", 10))
            .unwrap()
            .into(),
        InsertOne::new("items", doc(4, "delta", "y", 40))
            .unwrap()
            .into(),
        Get::new("items", Value::Int(2)).unwrap().into(),
        find.into(),
        CreateIndex::new("items", index).unwrap().into(),
        indexed_find.into(),
        ListIndexes::new("items").unwrap().into(),
        UpdateOne::new("items", Filter::eq("_id", Value::Int(2)).unwrap(), update)
            .unwrap()
            .into(),
        DeleteOne::new("items", Filter::eq("_id", Value::Int(4)).unwrap())
            .unwrap()
            .into(),
        final_find.into(),
    ]
}

fn projected(name: &str, score: i64) -> Document {
    Document::from_fields([
        ("name".into(), Value::String(name.into())),
        ("score".into(), Value::Int(score)),
    ])
    .unwrap()
}

fn assert_fixture_replies(replies: &[Reply]) {
    assert!(matches!(replies[0], Reply::CollectionCreated(_)));
    assert!(matches!(replies[1], Reply::CollectionCreated(_)));
    assert!(matches!(replies[2], Reply::CollectionDropped(_)));
    assert_eq!(replies[7], Reply::Document(Some(doc(2, "beta", "x", 20))));
    assert_eq!(
        replies[8],
        Reply::Found(vec![projected("delta", 40), projected("alpha", 30)]),
    );
    let Reply::IndexCreated(index) = &replies[9] else {
        panic!("create index returned the wrong reply");
    };
    assert_eq!(index.name().as_str(), "by_group_score");
    assert_eq!(index.state(), IndexState::Ready);
    assert_eq!(
        replies[10],
        Reply::Found(vec![doc(1, "alpha", "x", 30), doc(2, "beta", "x", 20)]),
    );
    let Reply::Indexes(indexes) = &replies[11] else {
        panic!("list indexes returned the wrong reply");
    };
    assert_eq!(indexes.len(), 1);
    assert_eq!(indexes[0].name().as_str(), "by_group_score");
    assert_eq!(indexes[0].state(), IndexState::Ready);
    let Reply::Updated(updated) = &replies[12] else {
        panic!("update returned the wrong reply");
    };
    assert_eq!(updated.matched_count(), 1);
    assert_eq!(updated.modified_count(), 1);
    assert_eq!(updated.document(), Some(&doc(2, "beta", "x", 25)));
    let Reply::Deleted(deleted) = &replies[13] else {
        panic!("delete returned the wrong reply");
    };
    assert_eq!(deleted.deleted_count(), 1);
    assert_eq!(deleted.document(), Some(&doc(4, "delta", "y", 40)));
    assert_eq!(
        replies[14],
        Reply::Found(vec![
            doc(3, "gamma", "y", 10),
            doc(2, "beta", "x", 25),
            doc(1, "alpha", "x", 30),
        ]),
    );
}

async fn execute_embedded(database: &DocumentDatabase, commands: &[Command]) -> Vec<Reply> {
    let mut replies = Vec::with_capacity(commands.len());
    for command in commands {
        replies.push(database.execute(command.clone()).await.unwrap());
    }
    replies
}

async fn execute_network(client: &mut DocumentClient, commands: &[Command]) -> Vec<Reply> {
    let mut replies = Vec::with_capacity(commands.len());
    for command in commands {
        replies.push(client.execute(command.clone()).await.unwrap());
    }
    replies
}

async fn transaction_fixture(session: &mut Session) -> (Reply, Commit, Reply, Commit) {
    session.begin(TxnOptions::durable()).await.unwrap();
    let inserted = session
        .execute(
            InsertOne::new("items", doc(100, "transactional", "z", 50))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    let durable = session.commit().await.unwrap();

    session.begin(TxnOptions::unsynced()).await.unwrap();
    let updated = session
        .execute(
            UpdateOne::new(
                "items",
                Filter::eq("_id", Value::Int(100)).unwrap(),
                Update::new().increment("score", Value::Int(1)).unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    let unsynced = session.commit().await.unwrap();
    (inserted, durable, updated, unsynced)
}

async fn network_transaction_fixture(
    client: &mut DocumentClient,
) -> (Reply, Commit, Reply, Commit) {
    client.begin(TxnOptions::durable()).await.unwrap();
    let inserted = client
        .execute(
            InsertOne::new("items", doc(100, "transactional", "z", 50))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    let durable = client.commit().await.unwrap();

    client.begin(TxnOptions::unsynced()).await.unwrap();
    let updated = client
        .execute(
            UpdateOne::new(
                "items",
                Filter::eq("_id", Value::Int(100)).unwrap(),
                Update::new().increment("score", Value::Int(1)).unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    let unsynced = client.commit().await.unwrap();
    (inserted, durable, updated, unsynced)
}

#[compio::test]
async fn document_client_matches_embedded_and_survives_graceful_restart() {
    let embedded_dir = TestDir::new("parity_embedded");
    let network_dir = TestDir::new("parity_network");
    let embedded_storage = Db::open(embedded_dir.path(), Options::default())
        .await
        .unwrap();
    let network_storage = Db::open(network_dir.path(), Options::default())
        .await
        .unwrap();
    let embedded = DocumentDatabase::open(embedded_storage.clone())
        .await
        .unwrap();
    let commands = fixture_commands();
    let embedded_replies = execute_embedded(&embedded, &commands).await;
    assert_fixture_replies(&embedded_replies);
    let mut embedded_session = embedded.session(SessionOptions::default());
    let embedded_transaction = transaction_fixture(&mut embedded_session).await;

    let addr = reserve_addr();
    let config = ServerConfig::new(addr);
    let expected_capabilities = capability::DOCUMENT
        | capability::TRANSACTIONS
        | capability::CURSORS
        | capability::CANCELLATION
        | capability::TIMEOUTS
        | capability::STRUCTURED_ERRORS
        | capability::PIPELINE;
    let server = Server::new(network_storage.clone(), config);
    run_server(&server, addr, |addr| async move {
        let mut client = connect(addr).await;
        assert_eq!(client.capabilities(), expected_capabilities);
        let network_replies = execute_network(&mut client, &commands).await;
        assert_eq!(network_replies, embedded_replies);
        assert_fixture_replies(&network_replies);

        let network_transaction = network_transaction_fixture(&mut client).await;
        assert_eq!(network_transaction, embedded_transaction);
        assert_eq!(network_transaction.1, Commit::Durable);
        assert_eq!(network_transaction.3, Commit::Unsynced);

        let mut first = connect(addr).await;
        let mut second = connect(addr).await;
        first.begin(TxnOptions::durable()).await.unwrap();
        second.begin(TxnOptions::durable()).await.unwrap();
        let conflict_update = UpdateOne::new(
            "items",
            Filter::eq("_id", Value::Int(1)).unwrap(),
            Update::new().increment("score", Value::Int(1)).unwrap(),
        )
        .unwrap();
        first.execute(conflict_update.clone().into()).await.unwrap();
        second.execute(conflict_update.into()).await.unwrap();
        assert_eq!(first.commit().await.unwrap(), Commit::Durable);
        let conflict = second.commit().await.unwrap_err();
        assert_eq!(conflict.code(), Some(ErrorCode::Conflict));
        assert!(conflict.is_retryable());
        assert!(
            conflict
                .message()
                .is_some_and(|message| !message.is_empty())
        );
        second.begin(TxnOptions::durable()).await.unwrap();
        second.rollback().await.unwrap();
        first.close().await.unwrap();
        second.close().await.unwrap();

        client.begin(TxnOptions::durable()).await.unwrap();
        let find = Find::new("items", Filter::all()).unwrap().with_options(
            FindOptions::new()
                .with_sort(Sort::new([SortField::ascending("_id").unwrap()]).unwrap()),
        );
        let first_batch = client.open_cursor(find.clone(), 1).await.unwrap();
        assert_eq!(first_batch.documents(), &[doc(1, "alpha", "x", 31)]);
        let closed_id = first_batch.cursor_id().expect("cursor must continue");
        client.close_cursor(closed_id).await.unwrap();
        let closed = client.get_more(closed_id, 1).await.unwrap_err();
        assert_eq!(closed.code(), Some(ErrorCode::NotFound));

        let first_batch = client.open_cursor(find, 2).await.unwrap();
        let cursor_id = first_batch.cursor_id().expect("cursor must continue");
        assert_eq!(
            first_batch.documents(),
            &[doc(1, "alpha", "x", 31), doc(2, "beta", "x", 25)],
        );
        let final_batch = client.get_more(cursor_id, 8).await.unwrap();
        assert_eq!(
            final_batch.documents(),
            &[doc(3, "gamma", "y", 10), doc(100, "transactional", "z", 51),],
        );
        assert_eq!(final_batch.cursor_id(), None);
        let exhausted = client.get_more(cursor_id, 1).await.unwrap_err();
        assert_eq!(exhausted.code(), Some(ErrorCode::NotFound));
        client.rollback().await.unwrap();
        client.close().await.unwrap();

        let replacement = connect(addr).await;
        replacement.close().await.unwrap();
    })
    .await;

    drop(server);
    network_storage.close().await.unwrap();
    drop(network_storage);
    embedded.close().await.unwrap();
    drop(embedded_session);
    drop(embedded);
    embedded_storage.close().await.unwrap();
    drop(embedded_storage);

    let reopened_storage = Db::open(network_dir.path(), Options::default())
        .await
        .unwrap();
    let reopened = DocumentDatabase::open(reopened_storage.clone())
        .await
        .unwrap();
    let reply = reopened
        .execute(Get::new("items", Value::Int(100)).unwrap().into())
        .await
        .unwrap();
    let Reply::Document(Some(document)) = reply else {
        panic!("committed document was not recovered");
    };
    assert_eq!(document, doc(100, "transactional", "z", 51));
    reopened.close().await.unwrap();
    drop(reopened);
    reopened_storage.close().await.unwrap();
}

#[compio::test]
async fn raw_handshake_is_versioned_truthful_and_required() {
    let dir = TestDir::new("handshake");
    let storage = Db::open(dir.path(), Options::default()).await.unwrap();
    let addr = reserve_addr();
    let server = Server::new(storage.clone(), ServerConfig::new(addr));

    run_server(&server, addr, |addr| async move {
        let mut old = raw_connect(addr).await;
        let rejected = exchange(&mut old, hello_frame(1, 1)).await;
        assert_eq!(rejected.header.opcode, Opcode::Hello);
        assert_eq!(rejected.header.request_id, 1);
        assert_wire_error(
            &rejected,
            Status::UnsupportedVersion,
            ErrorCode::UnsupportedVersion,
            false,
        );
        drop(old);

        let mut premature = raw_connect(addr).await;
        let request = DocumentRequest::Execute(Command::ListCollections);
        let rejected = exchange(&mut premature, document_frame(2, &request)).await;
        assert_wire_error(
            &rejected,
            Status::InvalidState,
            ErrorCode::InvalidState,
            false,
        );
        drop(premature);

        let mut wire = raw_connect(addr).await;
        let hello = raw_hello(&mut wire, 3).await;
        assert_eq!(hello.protocol_version, PROTOCOL_VERSION);
        let exact = capability::DOCUMENT
            | capability::TRANSACTIONS
            | capability::CURSORS
            | capability::CANCELLATION
            | capability::TIMEOUTS
            | capability::STRUCTURED_ERRORS
            | capability::PIPELINE;
        assert_eq!(hello.capabilities, exact);
        assert_eq!(hello.capabilities & capability::COMPRESS_ZSTD, 0);
        assert_eq!(hello.capabilities & capability::SNAPSHOT, 0);

        let malformed = exchange(
            &mut wire,
            frame(Opcode::DocumentCommand, 4, vec![DOCUMENT_PAYLOAD_VERSION]),
        )
        .await;
        assert_wire_error(
            &malformed,
            Status::InvalidArgument,
            ErrorCode::InvalidArgument,
            false,
        );
        let closed = exchange(&mut wire, frame(Opcode::Close, 5, Vec::new())).await;
        assert_eq!(closed.header.status, Status::Ok);
        assert_eq!(closed.header.request_id, 5);
    })
    .await;

    drop(server);
    storage.close().await.unwrap();
}

async fn seed_large(database: &DocumentDatabase, count: i64) {
    database
        .execute(CreateCollection::new("large").unwrap().into())
        .await
        .unwrap();
    let options = SessionOptions::default()
        .with_max_transaction_commands(usize::try_from(count).unwrap() + 1)
        .unwrap();
    let mut session = database.session(options);
    session.begin(TxnOptions::durable()).await.unwrap();
    for id in 0..count {
        session
            .execute(
                InsertOne::new("large", doc(id, "payload", "seed", count - id))
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
    }
    session.commit().await.unwrap();
}

fn slow_find() -> Find {
    Find::new("large", Filter::all()).unwrap().with_options(
        FindOptions::new().with_sort(
            Sort::new([
                SortField::ascending("score").unwrap(),
                SortField::descending("_id").unwrap(),
            ])
            .unwrap(),
        ),
    )
}

#[compio::test]
async fn raw_queue_bound_and_active_cancellation_are_structured() {
    let dir = TestDir::new("queue_cancel");
    let storage = Db::open(dir.path(), Options::default()).await.unwrap();
    let database = DocumentDatabase::open(storage.clone()).await.unwrap();
    seed_large(&database, 6_000).await;
    let addr = reserve_addr();
    let config = ServerConfig::new(addr)
        .with_max_queued_requests(1)
        .unwrap()
        .with_request_timeout(Duration::from_secs(10))
        .unwrap();
    let server = Server::new(storage.clone(), config);

    run_server(&server, addr, |addr| async move {
        let mut cancel_wire = raw_connect(addr).await;
        raw_hello(&mut cancel_wire, 1).await;
        assert_eq!(
            raw_document(
                &mut cancel_wire,
                2,
                &DocumentRequest::Begin(TxnOptions::durable()),
            )
            .await,
            DocumentResponse::Begun,
        );
        let staged = InsertOne::new("large", doc(99_999, "cancelled", "test", 1))
            .unwrap()
            .into();
        assert!(matches!(
            raw_document(&mut cancel_wire, 3, &DocumentRequest::Execute(staged),).await,
            DocumentResponse::Reply(Reply::Inserted(_)),
        ));

        let target_id = 4;
        cancel_wire
            .send(document_frame(
                target_id,
                &DocumentRequest::Execute(slow_find().into()),
            ))
            .await
            .unwrap();
        cancel_wire.send(cancel_frame(5, target_id)).await.unwrap();
        let mut responses = BTreeMap::new();
        for _ in 0..2 {
            let response = timeout(Duration::from_secs(10), cancel_wire.next())
                .await
                .expect("cancellation response deadline elapsed")
                .expect("server closed during cancellation")
                .unwrap();
            responses.insert(response.header.request_id, response);
        }
        assert_wire_error(
            &responses[&target_id],
            Status::Cancelled,
            ErrorCode::Cancelled,
            false,
        );
        assert_eq!(responses[&5].header.status, Status::Ok);
        drop(cancel_wire);

        let mut verifier = connect(addr).await;
        let reply = verifier
            .execute(Get::new("large", Value::Int(99_999)).unwrap().into())
            .await
            .unwrap();
        assert_eq!(reply, Reply::Document(None));
        verifier.close().await.unwrap();

        let mut blocker = connect(addr).await;
        blocker.begin(TxnOptions::durable()).await.unwrap();

        let mut queue_wire = raw_connect(addr).await;
        raw_hello(&mut queue_wire, 10).await;
        let blocking_index =
            IndexDefinition::new("queue_block", [IndexField::ascending("score").unwrap()]).unwrap();
        let requests = [
            (
                11,
                DocumentRequest::Execute(CreateIndex::new("large", blocking_index).unwrap().into()),
            ),
            (12, DocumentRequest::Execute(Command::ListCollections)),
            (13, DocumentRequest::Execute(Command::ListCollections)),
        ];
        for (id, request) in &requests {
            queue_wire.send(document_frame(*id, request)).await.unwrap();
        }

        let overflow = timeout(Duration::from_secs(10), queue_wire.next())
            .await
            .expect("queue overflow response deadline elapsed")
            .expect("server closed during queued requests")
            .unwrap();
        assert_eq!(overflow.header.request_id, 13);
        assert_wire_error(
            &overflow,
            Status::ResourceExhausted,
            ErrorCode::ResourceExhausted,
            false,
        );

        blocker.rollback().await.unwrap();
        blocker.close().await.unwrap();

        let mut responses = BTreeMap::new();
        for _ in 0..2 {
            let response = timeout(Duration::from_secs(10), queue_wire.next())
                .await
                .expect("queue response deadline elapsed")
                .expect("server closed during queued requests")
                .unwrap();
            responses.insert(response.header.request_id, response);
        }
        assert_eq!(responses[&11].header.status, Status::Ok);
        assert_eq!(responses[&12].header.status, Status::Ok);
        drop(queue_wire);
    })
    .await;

    drop(server);
    database.close().await.unwrap();
    drop(database);
    storage.close().await.unwrap();
}

#[compio::test]
async fn timeout_and_disconnect_rollback_release_session_resources() {
    let timeout_dir = TestDir::new("timeout");
    let timeout_storage = Db::open(timeout_dir.path(), Options::default())
        .await
        .unwrap();
    let timeout_database = DocumentDatabase::open(timeout_storage.clone())
        .await
        .unwrap();
    timeout_database
        .execute(CreateCollection::new("large").unwrap().into())
        .await
        .unwrap();
    let timeout_addr = reserve_addr();
    let timeout_server = Server::new(
        timeout_storage.clone(),
        ServerConfig::new(timeout_addr)
            .with_request_timeout(Duration::from_millis(10))
            .unwrap(),
    );

    run_server(&timeout_server, timeout_addr, |addr| async move {
        let mut blocker = connect(addr).await;
        blocker.begin(TxnOptions::durable()).await.unwrap();

        let mut client = connect(addr).await;
        let definition =
            IndexDefinition::new("timeout_index", [IndexField::ascending("score").unwrap()])
                .unwrap();
        let error = client
            .execute(CreateIndex::new("large", definition).unwrap().into())
            .await
            .unwrap_err();
        assert_eq!(error.code(), Some(ErrorCode::Timeout));
        assert!(error.message().is_some_and(|message| !message.is_empty()));
        assert!(error.is_retryable());

        blocker.rollback().await.unwrap();
        blocker.close().await.unwrap();
        client.begin(TxnOptions::durable()).await.unwrap();
        client.rollback().await.unwrap();
        client.close().await.unwrap();
    })
    .await;

    let reply = timeout_database
        .execute(ListIndexes::new("large").unwrap().into())
        .await
        .unwrap();
    assert_eq!(reply, Reply::Indexes(Vec::new()));
    drop(timeout_server);
    timeout_database.close().await.unwrap();
    drop(timeout_database);
    timeout_storage.close().await.unwrap();
    let disconnect_dir = TestDir::new("disconnect");
    let disconnect_storage = Db::open(disconnect_dir.path(), Options::default())
        .await
        .unwrap();
    let disconnect_database = DocumentDatabase::open(disconnect_storage.clone())
        .await
        .unwrap();
    disconnect_database
        .execute(CreateCollection::new("sessions").unwrap().into())
        .await
        .unwrap();
    for id in 1..=3 {
        disconnect_database
            .execute(
                InsertOne::new("sessions", doc(id, "existing", "test", id))
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
    }
    let disconnect_addr = reserve_addr();
    let session_options = SessionOptions::default().with_max_open_cursors(1).unwrap();
    let disconnect_server = Server::new(
        disconnect_storage.clone(),
        ServerConfig::new(disconnect_addr).with_session_options(session_options),
    );

    let shutdown_client = run_server(&disconnect_server, disconnect_addr, |addr| async move {
        let mut abandoned = connect(addr).await;
        abandoned.begin(TxnOptions::durable()).await.unwrap();
        abandoned
            .execute(
                InsertOne::new("sessions", doc(9, "abandoned", "test", 9))
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
        let batch = abandoned
            .open_cursor(Find::new("sessions", Filter::all()).unwrap(), 1)
            .await
            .unwrap();
        assert!(batch.cursor_id().is_some());
        drop(abandoned);

        let mut verifier = connect(addr).await;
        let reply = verifier
            .execute(Get::new("sessions", Value::Int(9)).unwrap().into())
            .await
            .unwrap();
        assert_eq!(reply, Reply::Document(None));
        verifier.begin(TxnOptions::durable()).await.unwrap();
        let batch = verifier
            .open_cursor(Find::new("sessions", Filter::all()).unwrap(), 1)
            .await
            .unwrap();
        let cursor = batch.cursor_id().expect("cursor must remain open");
        verifier.close_cursor(cursor).await.unwrap();
        verifier.rollback().await.unwrap();
        verifier.close().await.unwrap();

        let closed = connect(addr).await;
        closed.close().await.unwrap();
        let mut live = connect(addr).await;
        live.begin(TxnOptions::durable()).await.unwrap();
        live.execute(
            InsertOne::new("sessions", doc(10, "shutdown", "test", 10))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
        let batch = live
            .open_cursor(Find::new("sessions", Filter::all()).unwrap(), 1)
            .await
            .unwrap();
        assert!(batch.cursor_id().is_some());
        live
    })
    .await;
    drop(shutdown_client);
    let reply = disconnect_database
        .execute(Get::new("sessions", Value::Int(10)).unwrap().into())
        .await
        .unwrap();
    assert_eq!(reply, Reply::Document(None));

    drop(disconnect_server);
    disconnect_database.close().await.unwrap();
    drop(disconnect_database);
    disconnect_storage.close().await.unwrap();
}
