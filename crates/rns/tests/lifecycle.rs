use anyhow::Result;
use huginn_rns::{address, Node};
use std::{fs, thread, time::Duration};

#[test]
fn profile_and_shutdown() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("config");
    assert!(Node::open(&path).is_err());
    fs::write(
        &path,
        "[reticulum]\n share_instance = No\n enable_transport = No\n[interfaces]\n",
    )?;
    let node = Node::open(&path)?;
    assert_eq!(address(&node.address)?, node.address);
    assert!(Node::open(&path).is_err());
    thread::scope(|s| {
        let reader = s.spawn(|| node.next());
        let waiting = s.spawn(|| node.call(&"7".repeat(32), "/echo", b"", 30_000));
        thread::sleep(Duration::from_millis(50));
        node.close();
        assert!(reader.join().unwrap().is_err());
        assert!(waiting.join().unwrap().is_err());
    });
    let second = Node::open(&path)?;
    assert_eq!(node.address, second.address);
    drop(node);
    assert!(Node::open(&path).is_err());
    Ok(())
}
