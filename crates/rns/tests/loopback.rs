use anyhow::Result;
use huginn_rns::Node;
use std::{fs, net::TcpListener};

#[test]
#[ignore = "requires loopback TCP"]
fn rust_to_rust() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
    let prefix = include_str!("loopback.conf");
    let server = dir.path().join("config");
    fs::write(
        &server,
        format!(
            "{prefix} type = TCPServerInterface\n listen_ip = 127.0.0.1\n listen_port = {port}\n"
        ),
    )?;
    let client = dir.path().join("client");
    fs::create_dir(&client)?;
    let path = client.join("config");
    fs::write(
        &path,
        format!(
            "{prefix} type = TCPClientInterface\n target_host = 127.0.0.1\n target_port = {port}\n"
        ),
    )?;
    let a = Node::open(&server)?;
    let b = Node::open(&path)?;
    let payload: Vec<u8> = (0..131072u32)
        .map(|i| (i.wrapping_mul(123456789) >> 24) as u8)
        .collect();
    for (out, incoming) in [(&b, &a), (&a, &b)] {
        for data in [b"hello".as_slice(), payload.as_slice()] {
            let response = out.call(&incoming.address, "/huginn/v1", data, 30_000)?;
            assert!(response.is_empty());
            let frame = incoming.next()?;
            assert_eq!(frame[0], 0);
            assert_eq!(&frame[1..33], out.address.as_bytes());
            assert_eq!(&frame[33..], data);
        }
    }
    Ok(())
}
