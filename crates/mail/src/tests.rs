//! The SMTP client against local sockets: reply framing and the delivery deadline.

use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::connection::Connection;
use crate::smtp::{SmtpConfig, SmtpTransport, TlsMode};
use crate::{Error, Message, Transport};

fn sample_message() -> Message {
    Message {
        to: "ada@example.test".to_owned(),
        subject: "Confirm your address".to_owned(),
        text: "Confirm at https://social.test/confirm".to_owned(),
        html: None,
    }
}

fn config(port: u16) -> SmtpConfig {
    SmtpConfig {
        host: "127.0.0.1".to_owned(),
        port,
        username: None,
        password: None,
        from: "noreply@example.test".to_owned(),
        tls: TlsMode::None,
    }
}

/// `rustls` is compiled with both crypto providers here: the workspace selects `ring`,
/// while `tokio-rustls` defaults to `aws-lc-rs`, so the process default must be named.
fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// Binds a listener on an ephemeral loopback port and returns it with that port.
async fn listener() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let port = listener.local_addr().expect("local addr").port();
    (listener, port)
}

/// Answers one connection with `reply` and then closes it.
async fn plain_connection_to(reply: &'static str) -> Connection {
    let (listener, port) = listener().await;
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        stream
            .write_all(reply.as_bytes())
            .await
            .expect("write reply");
    });
    let tcp = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect");
    Connection::plain(tcp)
}

/// Speaks just enough SMTP for one delivery, answering every command with a bare
/// three-digit code and no text, which RFC 5321 §4.2.1 permits.
async fn bare_reply_server(listener: TcpListener) {
    let (stream, _) = listener.accept().await.expect("accept");
    let (read_half, mut writer) = stream.into_split();
    let mut lines = BufReader::new(read_half).lines();
    writer.write_all(b"220\r\n").await.expect("greeting");
    for reply in ["250", "250", "250", "354"] {
        let command = lines
            .next_line()
            .await
            .expect("read command")
            .expect("command line");
        assert!(!command.is_empty(), "empty command");
        writer
            .write_all(format!("{reply}\r\n").as_bytes())
            .await
            .expect("write reply");
    }
    loop {
        let line = lines
            .next_line()
            .await
            .expect("read data line")
            .expect("data line");
        if line == "." {
            break;
        }
    }
    writer
        .write_all(b"250\r\n")
        .await
        .expect("message accepted");
    let quit = lines
        .next_line()
        .await
        .expect("read quit")
        .expect("quit line");
    assert_eq!(quit, "QUIT");
    writer.write_all(b"221\r\n").await.expect("goodbye");
}

#[tokio::test]
async fn expect_accepts_bare_three_digit_final_reply() {
    let mut connection = plain_connection_to("250\r\n").await;
    connection
        .expect("250")
        .await
        .expect("a bare final reply ends the reply");
}

#[tokio::test]
async fn expect_reads_multiline_reply_to_final_line() {
    let mut connection = plain_connection_to("250-first\r\n250 second\r\n").await;
    connection
        .expect("250")
        .await
        .expect("a continuation line is followed by its final line");
}

#[tokio::test]
async fn expect_rejects_a_different_code() {
    let mut connection = plain_connection_to("550 no such user\r\n").await;
    let error = connection
        .expect("250")
        .await
        .expect_err("a different code is not accepted");
    assert!(
        matches!(error, Error::Transport(_)),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn deliver_completes_against_bare_three_digit_replies() {
    install_crypto_provider();
    let (listener, port) = listener().await;
    let server = tokio::spawn(bare_reply_server(listener));
    let transport = SmtpTransport::new(config(port));
    let message = sample_message();
    let delivered = tokio::time::timeout(Duration::from_secs(5), transport.send(&message))
        .await
        .expect("delivery finished before the test deadline");
    delivered.expect("delivery succeeds");
    server.await.expect("server task");
}

#[tokio::test]
async fn deliver_times_out_when_the_server_never_answers() {
    install_crypto_provider();
    let (listener, port) = listener().await;
    let server = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.expect("accept");
        std::future::pending::<()>().await;
    });
    let transport = SmtpTransport::new(config(port)).with_timeout(Duration::from_millis(100));
    let message = sample_message();
    let result = tokio::time::timeout(Duration::from_secs(5), transport.send(&message))
        .await
        .expect("the transport deadline fired before the test deadline");
    let error = result.expect_err("a stalled server is a transport error");
    assert!(
        matches!(error, Error::Transport(_)),
        "unexpected error: {error}"
    );
    assert!(
        error.to_string().contains("timed out"),
        "unexpected error: {error}"
    );
    server.abort();
}
