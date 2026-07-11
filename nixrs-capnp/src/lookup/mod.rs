use capnp::capability::{FromClientHook, Rc};
use capnp::traits::{HasTypeId, SetterInput};

use crate::capnp::lookup_capnp;

pub trait LookupParams: SetterInput<Self::Params> {
    type Params: capnp::traits::Owned;
    type Return: FromClientHook + HasTypeId;
}

pub struct CapLookup {
    client: lookup_capnp::cap_lookup::Client,
}

impl CapLookup {
    pub fn new(client: lookup_capnp::cap_lookup::Client) -> Self {
        Self { client }
    }

    pub fn into_client(self) -> lookup_capnp::cap_lookup::Client {
        self.client
    }

    pub async fn lookup_params<P>(&self, params: P) -> capnp::Result<Option<P::Return>>
    where
        P: LookupParams,
    {
        let mut req = self.client.lookup_request();
        let mut b = req.get().init_priority(1).get(0);
        b.reborrow().init_params().set_as::<P::Params>(params)?;
        b.set_cap_type(P::Return::TYPE_ID);
        let res = req.send().promise.await?;
        let r = res.get()?;
        if r.has_selected() {
            let cap_type = r.get_selected()?.get_cap_type();
            if cap_type != P::Return::TYPE_ID {
                return Err(capnp::Error::failed(format!(
                    "Returned capability 0x{cap_type:x} does not match requested 0x{:x}",
                    P::Return::TYPE_ID
                )));
            }
            Ok(Some(
                r.get_selected()?
                    .get_cap()
                    .get_as_capability::<P::Return>()?,
            ))
        } else {
            Ok(None)
        }
    }

    pub async fn required_lookup_params<P>(&self, params: P) -> capnp::Result<P::Return>
    where
        P: LookupParams,
    {
        self.lookup_params::<P>(params).await?.ok_or_else(|| {
            capnp::Error::failed(format!(
                "Missing required capability 0x{:x}",
                P::Return::TYPE_ID
            ))
        })
    }

    pub async fn lookup<C>(&self) -> capnp::Result<Option<C>>
    where
        C: FromClientHook + HasTypeId,
    {
        let mut req = self.client.lookup_request();
        req.get().init_priority(1).get(0).set_cap_type(C::TYPE_ID);
        let res = req.send().promise.await?;
        let r = res.get()?;
        if r.has_selected() {
            let cap_type = r.get_selected()?.get_cap_type();
            if cap_type != C::TYPE_ID {
                return Err(capnp::Error::failed(format!(
                    "Returned capability 0x{cap_type:x} does not match requested 0x{:x}",
                    C::TYPE_ID
                )));
            }
            Ok(Some(r.get_selected()?.get_cap().get_as_capability::<C>()?))
        } else {
            Ok(None)
        }
    }

    pub async fn required_lookup<C>(&self) -> capnp::Result<C>
    where
        C: FromClientHook + HasTypeId,
    {
        self.lookup::<C>().await?.ok_or_else(|| {
            capnp::Error::failed(format!("Missing required capability 0x{:x}", C::TYPE_ID))
        })
    }

    pub fn lookup_pipeline<C>(&self) -> capnp::Result<C>
    where
        C: FromClientHook + HasTypeId,
    {
        let mut req = self.client.lookup_request();
        req.get().init_priority(1).get(0).set_cap_type(C::TYPE_ID);
        let hook = req.send().pipeline.get_selected().get_cap().as_cap();
        Ok(C::new(hook))
    }
}

pub trait ParamsCap {
    fn cap_type(&self) -> u64;
    fn add_ref(&self) -> Box<dyn ParamsCap>;
    fn make_cap(
        &self,
        params: lookup_capnp::matcher::Reader,
    ) -> capnp::Result<Option<capnp::capability::Client>>;
}

struct LookupParamsCap {
    lookup: Box<dyn ParamsCap>,
}
impl Clone for LookupParamsCap {
    fn clone(&self) -> Self {
        Self {
            lookup: self.lookup.add_ref(),
        }
    }
}
impl ParamsCap for LookupParamsCap {
    fn cap_type(&self) -> u64 {
        self.lookup.cap_type()
    }

    fn add_ref(&self) -> Box<dyn ParamsCap> {
        self.lookup.add_ref()
    }

    fn make_cap(
        &self,
        params: lookup_capnp::matcher::Reader,
    ) -> capnp::Result<Option<capnp::capability::Client>> {
        self.lookup.make_cap(params)
    }
}
impl<C> ParamsCap for C
where
    C: HasTypeId + FromClientHook + 'static,
{
    fn cap_type(&self) -> u64 {
        C::TYPE_ID
    }

    fn add_ref(&self) -> Box<dyn ParamsCap> {
        Box::new(C::new(self.as_client_hook().add_ref()))
    }

    fn make_cap(
        &self,
        _params: lookup_capnp::matcher::Reader,
    ) -> capnp::Result<Option<capnp::capability::Client>> {
        Ok(Some(capnp::capability::Client::new(
            self.as_client_hook().add_ref(),
        )))
    }
}

struct FnParamsCap<F> {
    cap_type: u64,
    f: F,
}

impl<F, C> ParamsCap for FnParamsCap<F>
where
    F: Fn(lookup_capnp::matcher::Reader) -> capnp::Result<Option<C>> + Clone + 'static,
    C: FromClientHook,
{
    fn cap_type(&self) -> u64 {
        self.cap_type
    }

    fn add_ref(&self) -> Box<dyn ParamsCap> {
        Box::new(FnParamsCap {
            cap_type: self.cap_type,
            f: self.f.clone(),
        })
    }

    fn make_cap(
        &self,
        params: lookup_capnp::matcher::Reader,
    ) -> capnp::Result<Option<capnp::capability::Client>> {
        Ok((self.f)(params)?.map(FromClientHook::cast_to))
    }
}

#[derive(Default)]
pub struct CapRegistry {
    caps: Vec<LookupParamsCap>,
}

impl CapRegistry {
    pub fn new() -> Self {
        Default::default()
    }

    pub fn add_lookup_fn<F, C>(&mut self, f: F)
    where
        F: Fn(lookup_capnp::matcher::Reader) -> capnp::Result<Option<C>> + Clone + 'static,
        C: HasTypeId + FromClientHook,
    {
        self.add_lookup(FnParamsCap {
            cap_type: C::TYPE_ID,
            f,
        });
    }

    pub fn add_lookup<P>(&mut self, lookup: P)
    where
        P: ParamsCap + 'static,
    {
        self.caps.push(LookupParamsCap {
            lookup: Box::new(lookup),
        });
    }
}

impl lookup_capnp::cap_lookup::Server for CapRegistry {
    async fn lookup(
        self: Rc<Self>,
        params: lookup_capnp::cap_lookup::LookupParams,
        mut result: lookup_capnp::cap_lookup::LookupResults,
    ) -> capnp::Result<()> {
        let rl = params.get()?.get_priority()?;
        for r in rl.iter() {
            let ty = r.get_cap_type();
            if let Some(cap) = self.caps.iter().find(|cap| ty == cap.cap_type())
                && let Some(client) = cap.make_cap(r)?
            {
                let mut b = result.get().init_selected();
                b.set_cap_type(cap.cap_type());
                b.init_cap().set_as_capability(client.hook);
                return Ok(());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod unittests {
    use capnp_rpc::new_client;

    use crate::{capnp::lookup_capnp, lookup::CapRegistry};

    #[test]
    fn lslsl() {
        let mut r = CapRegistry::new();
        r.add_lookup_fn(|_| {
            let r2 = CapRegistry::new();
            let c2: lookup_capnp::cap_lookup::Client = new_client(r2);
            Ok(Some(c2))
        });
    }
}
