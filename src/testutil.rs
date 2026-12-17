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
}
