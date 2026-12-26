//! The shared `cfg(test)` wire fakes the retry and rebuild classifiers are judged against.
//! Declared `#[cfg(all(test, feature = "service"))] mod testutil;` from `lib.rs`, like the live
//! harness `src/livetest.rs`, so none of it is compiled into the library or the shipping binary:
//! it is the in-crate sibling of the integration harness `tests/common/`, reachable by the
//! `#[cfg(test)]` modules of the service modules that cannot reach `tests/` (the statements and
//! the error shapes they prove are private to their modules).
//!
//! A driver error for an *answered* PostgreSQL statement cannot be built in a test: its
//! constructor is crate-private (the same fact that sends `supervisor`'s `is_closed()` arm to an
//! integration scenario). So the only way to hold a real `40P01`, or a real `57P01`, is to be
//! answered one over a real wire. That fake lives here, not beside one caller, because two
//! classifiers read the very same shaped error and reach opposite verdicts on it: `supervisor`'s
//! `is_overload` asks whether a failed write should be repeated (a deadlocked answer: yes), the
//! engine's `connect::server_gone` asks whether a failed rebuild should only be waited for (the
//! same answer: it is a server that is there, so yes — wait, do not fail). One fake, one shape,
//! both questions.
//!
//! The second fake, `fakes::pg_scripted`, is the in-memory session for a test that proves what a
//! client sends without a server. Its server side ends with its script: the first request it has no
//! answer for closes the session, so the request fails at once. A test whose premise has changed
//! (the code under test now sends a statement the script never expected) then fails in
//! milliseconds rather than waiting forever for an answer.

// The fake sits in a `#[cfg(test)]` module of its own (so the mechanical guard reads its
// canned-wire bytes as a fixture, not as product code) and is re-exported here for the callers. The
// re-export is kept ABOVE the module: clippy's `items_after_test_module` forbids items after one.
pub(crate) use fakes::pg_answered;

#[cfg(test)]
pub(crate) mod fakes {
    use std::time::Duration;

    /// A loopback fake that completes the startup handshake and then answers every `simple_query`
    /// with `ErrorResponse` (its `C` field is `code`) followed by `ReadyForQuery`, and returns the
    /// error the driver handed back for one statement — an anyhow chain shaped like a real write
    /// failure, with the driver's own error inside it. A driver error for an *answered* statement
    /// cannot be built in a test (its constructor is crate-private, the same fact that sends the
    /// `is_closed()` arm to an integration scenario), so the only way to hold a real 40P01 is
    /// to be answered one over a real wire. The handshake bytes are the fence's
    /// `handshake_then_park` fake.
    pub(crate) async fn pg_answered(code: &str, message: &str) -> anyhow::Error {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port to fake a server on");
        let addr = listener.local_addr().expect("the bound address");
        let (code, message) = (code.to_string(), message.to_string());
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("the test connection");
            let mut buf = [0u8; 4096];
            // The startup packet arrives at once and its bytes are not examined: the canned
            // answer below says yes whatever it asks.
            let _ = sock.read(&mut buf).await;
            sock.write_all(&[
                b'R', 0, 0, 0, 8, 0, 0, 0, 0, // AuthenticationOk
                b'K', 0, 0, 0, 12, 0, 0, 0, 1, 0, 0, 0, 1, // BackendKeyData
                b'Z', 0, 0, 0, 5, b'I', // ReadyForQuery, idle
            ])
            .await
            .expect("the canned handshake reaches the client");
            loop {
                let mut hdr = [0u8; 5];
                if sock.read_exact(&mut hdr).await.is_err() {
                    break; // the client went away
                }
                let len = u32::from_be_bytes(hdr[1..5].try_into().expect("a 4-byte length"));
                // The length counts itself, so the payload behind the five bytes already read is
                // `len - 4` of them: reading three bytes too many would sit there forever.
                let mut body = vec![0u8; len.saturating_sub(4) as usize];
                if !body.is_empty() && sock.read_exact(&mut body).await.is_err() {
                    break;
                }
                if hdr[0] != b'Q' {
                    continue; // a Terminate, or anything that is not a statement to answer
                }
                let mut fields = Vec::new();
                for (k, v) in [
                    ('S', "ERROR"),
                    ('V', "ERROR"),
                    ('C', code.as_str()),
                    ('M', message.as_str()),
                ] {
                    fields.push(k as u8);
                    fields.extend_from_slice(v.as_bytes());
                    fields.push(0);
                }
                fields.push(0); // the field list's own terminator
                let mut out = Vec::new();
                out.push(b'E');
                out.extend_from_slice(&((fields.len() + 4) as u32).to_be_bytes());
                out.extend_from_slice(&fields);
                out.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                sock.write_all(&out)
                    .await
                    .expect("the answer reaches the client");
            }
        });
        let (client, conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=nobody dbname=nobody",
                addr.port()
            ),
            tokio_postgres::NoTls,
        )
        .await
        .expect("the canned handshake completes a real session");
        let served = tokio::spawn(async move {
            let _ = conn.await;
        });
        let answered = tokio::time::timeout(
            Duration::from_secs(30),
            client.simple_query("DELETE FROM lvt_pgdeadlock.lvt_links WHERE id IN (1, 2)"),
        )
        .await
        .expect("the fake answers the statement, it does not go silent");
        let e = answered.expect_err("the fake answers this statement with an ErrorResponse");
        drop(client);
        served.abort();
        server.abort();
        // The context a target write carries, so the chain under test is the one `write_op` sees.
        anyhow::Error::from(e).context("write op")
    }

    /// How long [`pg_scripted`]'s server waits for the client's next message before it closes the
    /// session: a fake its test stopped talking to ends by itself instead of parking its task.
    const SCRIPT_IDLE: Duration = Duration::from_secs(30);

    /// A PostgreSQL session over an in-memory pipe whose server side is a script.
    ///
    /// The server completes the startup handshake. It then answers each request the client
    /// completes, a simple `Query` (`Q`) or an extended-protocol batch ended by `Sync` (`S`), with
    /// the next of `replies`, written verbatim as backend bytes.
    ///
    /// Once the script is used up, the next request closes the pipe. The request under test then
    /// fails at once with a closed-connection error instead of waiting forever for an answer the
    /// script never had.
    ///
    /// The client's goodbye (`Terminate`, `X`) ends the session as well. The handle yields, in
    /// order, the tag of every message the client sent after its startup packet.
    pub(crate) async fn pg_scripted(
        replies: Vec<Vec<u8>>,
    ) -> (tokio_postgres::Client, tokio::task::JoinHandle<Vec<u8>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
        async fn read(s: &mut DuplexStream, buf: &mut [u8]) -> std::io::Result<()> {
            match tokio::time::timeout(SCRIPT_IDLE, s.read_exact(buf)).await {
                Ok(r) => r.map(drop),
                Err(_) => Err(std::io::ErrorKind::TimedOut.into()),
            }
        }
        let (ours, mut server) = tokio::io::duplex(64 * 1024);
        let heard = tokio::spawn(async move {
            let mut heard = Vec::new();
            // The startup packet: a length that counts itself, then a body not examined here.
            let mut len = [0u8; 4];
            if read(&mut server, &mut len).await.is_err() {
                return heard;
            }
            let mut startup = vec![0u8; (u32::from_be_bytes(len) as usize).saturating_sub(4)];
            if read(&mut server, &mut startup).await.is_err() {
                return heard;
            }
            let handshake = [
                b'R', 0, 0, 0, 8, 0, 0, 0, 0, // AuthenticationOk
                b'K', 0, 0, 0, 12, 0, 0, 0, 1, 0, 0, 0, 1, // BackendKeyData
                b'Z', 0, 0, 0, 5, b'I', // ReadyForQuery, idle
            ];
            if server.write_all(&handshake).await.is_err() {
                return heard;
            }
            let mut replies = replies.into_iter();
            loop {
                let mut hdr = [0u8; 5];
                if read(&mut server, &mut hdr).await.is_err() {
                    break;
                }
                heard.push(hdr[0]);
                let len = u32::from_be_bytes(hdr[1..5].try_into().expect("a 4-byte length"));
                let mut body = vec![0u8; (len as usize).saturating_sub(4)];
                if read(&mut server, &mut body).await.is_err() {
                    break;
                }
                match hdr[0] {
                    b'X' => break,
                    // A request is complete: the script answers it, or, used up, closes the pipe
                    // (the server end drops when this task returns).
                    b'Q' | b'S' => {
                        let Some(reply) = replies.next() else {
                            break;
                        };
                        if server.write_all(&reply).await.is_err() {
                            break;
                        }
                    }
                    // Parse, Bind, Describe, Execute: parts of a batch its `Sync` completes.
                    _ => {}
                }
            }
            heard
        });
        let (client, session) = tokio_postgres::Config::new()
            .user("lv")
            .connect_raw(ours, tokio_postgres::NoTls)
            .await
            .expect("the scripted handshake completes a session");
        tokio::spawn(async move {
            let _ = session.await;
        });
        (client, heard)
    }

    /// The script's own promise. A scripted request is answered, and the first request past the
    /// end of the script fails at once, closed rather than left waiting. The record names every
    /// message the client sent.
    #[tokio::test]
    async fn pg_scripted_answers_its_script_and_fails_fast_past_its_end() {
        // How long a request past the script may take to fail: far above the microseconds the
        // close takes, far below `SCRIPT_IDLE`, so a close by the idle bound would fail this test.
        const BOUND: Duration = Duration::from_secs(5);
        // CommandComplete("SELECT 0") then ReadyForQuery: the whole answer to one simple query.
        let answer = b"C\0\0\0\x0dSELECT 0\0Z\0\0\0\x05I".to_vec();
        let (client, heard) = pg_scripted(vec![answer]).await;
        client
            .batch_execute("SELECT 1")
            .await
            .expect("the scripted request is answered");
        let past = tokio::time::timeout(BOUND, client.batch_execute("SELECT 2"))
            .await
            .expect("a request past the script fails at once, it is not left waiting");
        let e = past.expect_err("the script has no answer for a second request");
        assert!(e.is_closed(), "the session closes under the request: {e}");
        drop(client);
        assert_eq!(
            heard.await.unwrap(),
            b"QQ",
            "two statements and nothing else"
        );

        // A client that asks nothing sends only its goodbye.
        let (client, heard) = pg_scripted(Vec::new()).await;
        drop(client);
        assert_eq!(heard.await.unwrap(), b"X");
    }
}
