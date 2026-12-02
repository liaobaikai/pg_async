#[cfg(test)]
mod tests {
    use pg_async::{Lsn, ReplicationClient, ReplicationConfig};

    #[tokio::test]
    async fn test() {
        let config = ReplicationConfig::new(
            "xxxx",
            5432,
            "edb",
            "xx",
            "postgres",
            Lsn(0x1A88F930),
        );
        let mut client = ReplicationClient::connect(config).await.unwrap();
        println!("client: {:?}", client);
        while let Some(ev) = client.recv().await.unwrap() {
            println!("ev: {:?}", ev);
        }
    }
}
