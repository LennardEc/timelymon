use crate::types::TDataTime;
use crate::types::TDataTime::TimePoint;
use timely::dataflow::operators::Capability;

#[derive(Debug)]
pub struct MinimalCapabilityRetainer {
    pub capas_opt: Option<Capability<TDataTime>>,
}

impl MinimalCapabilityRetainer {
    pub(crate) fn init() -> Self {
        MinimalCapabilityRetainer { capas_opt: None }
    }

    pub(crate) fn register_capability(self: &mut Self, capas: Capability<TDataTime>) {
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

    pub(crate) fn compare_and_get_lower(
        self: &mut Self,
        capas: Capability<TDataTime>,
    ) -> Capability<TDataTime> {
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

    /// The retained capability, if one is held. Returns None instead of
    /// panicking when the retainer is empty (never registered, or already
    /// reset/reset_if'd). Callers use this as the emission fallback when the
    /// operator's own `cap` is None; a None result means there is no capability
    /// to emit under, which only arises post-EOS-flush (nothing left to emit),
    /// so the caller must SKIP the emission rather than unwrap-and-abort the
    /// worker (a worker abort wedges its peers).
    pub(crate) fn get_capability(self: &Self) -> Option<Capability<TDataTime>> {
        self.capas_opt.clone()
    }

    pub(crate) fn reset(self: &mut Self) {
        self.capas_opt = None;
    }

    pub(crate) fn reset_if(self: &mut Self, tp: usize) {
        if let Some(cap) = &mut self.capas_opt {
            if let TimePoint(inner_tp) = cap.time().clone() {
                if inner_tp <= tp {
                    self.capas_opt = None;
                }
            } else {
                self.capas_opt = None;
            }
        } else {
            self.capas_opt = None;
        }
    }
}
