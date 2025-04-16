use timely::dataflow::operators::Capability;
use crate::types::TDataTime;

#[derive(Debug)]
pub struct MinimalCapabilityRetainerData {
    capas_opt: Option<Capability<TDataTime>>,
}

pub trait MinimalCapabilityRetainer {
    fn init() -> Self;
    fn register_capability(self: &mut Self, capas: Capability<TDataTime>);
    fn compare_and_get_lower(self: &mut Self, capas: Capability<TDataTime>) -> Capability<TDataTime>;
    fn get_capability(self: &mut Self) -> Capability<TDataTime>;
    fn reset(self: &mut Self);
}

impl MinimalCapabilityRetainer for MinimalCapabilityRetainerData {
    fn init() -> Self {
        MinimalCapabilityRetainerData { capas_opt: None }
    }

    fn register_capability(self: &mut Self, capas: Capability<TDataTime>) {
        self.capas_opt = if let Some(cap) = self.capas_opt.clone() {
            if cap.time().ge(capas.time()) {
                Some(capas)
            } else {
                Some(cap)
            }
        } else {
            Some(capas)
        }
    }

    fn compare_and_get_lower(self: &mut Self, capas: Capability<TDataTime>) -> Capability<TDataTime> {
        if let Some(caps) = self.capas_opt.clone() {
            if caps.time().le(capas.time()) {
                caps
            } else {
                capas
            }
        } else {
            capas
        }
    }

    fn get_capability(self: &mut Self) -> Capability<TDataTime> {
        self.capas_opt.clone().unwrap()
    }

    fn reset(self: &mut Self) {
        self.capas_opt = None;
    }
}