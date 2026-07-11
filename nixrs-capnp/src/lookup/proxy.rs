use tokio::net::unix::UCred;

type Certificate = Vec<u8>;
type PublicKey = Vec<u8>;
pub enum Principal {
    Posix(UCred),
    X509Certificate(Certificate),
    Key(PublicKey),
}

pub struct ProxyClient {
    client: lookup_capnp::proxy_cap_lookup::Client,
}

impl ProxyClient {
    pub fn new(client: lookup_capnp::proxy_cap_lookup::Client) -> Self {
        Self { client }
    }

    pub fn from_lookup(client: lookup_capnp::cap_lookup::Client) -> Self {
        let lookup = CapLookup::new(client.clone());
        Self {
            client: new_future_client(async move {
                if let Some(client) = lookup.lookup().await? {
                    Ok(client)
                } else {
                    Ok(new_client(NoopProxyServer::new(client)))
                }
            }),
        }
    }
}

pub struct NoopProxyServer {
    client: lookup_capnp::cap_lookup::Client,
}

impl NoopProxyServer {
    pub fn new(client: lookup_capnp::cap_lookup::Client) -> Self {
        Self { client }
    }
}

impl lookup_capnp::proxy_cap_lookup::Server for NoopProxyServer {
    fn forward(
        &mut self,
        _: lookup_capnp::proxy_cap_lookup::ForwardParams,
        mut result: lookup_capnp::proxy_cap_lookup::ForwardResults,
    ) -> Promise<(), capnp::Error> {
        result.get().set_lookup(self.client.clone());
        Promise::ok(())
    }
}
