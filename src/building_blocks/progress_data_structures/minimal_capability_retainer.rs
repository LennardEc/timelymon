use crate::types::TDataTime;
use timely::dataflow::operators::Capability;

#[derive(Debug)]
pub struct MinimalCapabilityRetainer {
    pub capas_opt: Option<Capability<TDataTime>>,
}

impl MinimalCapabilityRetainer {
    pub(crate) fn init() -> Self {
        MinimalCapabilityRetainer { capas_opt: None }
    }

    /// Retain a capability able to emit at `tp`, preferring the operator's own.
    ///
    /// It cannot be minted from the input message capability that prompted it.
    /// A message arrives at an exact `TimePoint(t)`, and under the interval order
    /// nothing above an exact point is WIDER than it, so `msg.delayed(&open(t))`
    /// is a request to go backward and timely rejects it. The operator's own
    /// capability is the open one, and it is the only thing that can mint another.
    ///
    /// Open rather than exact because the retained capability is an emission
    /// fallback: callers stamp whatever time-point turns out to be lowest off it,
    /// not the one it was registered for. If the operator's capability has already
    /// advanced past `tp` the request is clamped to where it now stands, which is
    /// sound: advancing it was already the promise not to emit below there.
    ///
    /// When the operator has released its capability (post-EOS) `fallback` is
    /// retained instead: an EXACT capability minted from the input message. That
    /// path is why `fallback` exists at all -- doing nothing there leaves the
    /// retainer empty, the caller's fallback emission is skipped, and verdicts are
    /// silently DROPPED in release builds where the `debug_assert` is compiled out.
    pub(crate) fn register_at<F>(
        self: &mut Self,
        own_cap: Option<&Capability<TDataTime>>,
        tp: usize,
        fallback: F,
    ) where
        F: FnOnce() -> Capability<TDataTime>,
    {
        match own_cap {
            Some(own) => {
                let at = tp.max(own.time().unwrap());
                self.register_capability(own.delayed(&TDataTime::open(at)));
            }
            // LAZY on purpose. The fallback mints from the input capability, and
            // under a non-zero path summary that mint is only legal at the exact
            // shifted time-point, so evaluating it on the common path panics on
            // every message.
            None => self.register_capability(fallback()),
        }
    }

    /// A capability under which to stamp a batch whose lowest result sits at `tp`.
    ///
    /// Prefers the exact `tp`. When the retained capability cannot reach it the
    /// capability's OWN time is used instead: that happens post-EOS, where the only
    /// thing left is an exact message capability and distinct exact points are
    /// mutually unreachable. Its time is at or below `tp`, so the batch is
    /// announced no later than its contents, which is the conservative direction.
    /// Returning `None` here would drop the verdicts entirely.
    pub(crate) fn emit_at(self: &Self, tp: usize) -> Option<Capability<TDataTime>> {
        let cap = self.capas_opt.as_ref()?;
        Some(
            cap.try_delayed(&TDataTime::TimePoint(tp))
                .unwrap_or_else(|| cap.clone()),
        )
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

    /// Drop the retained capability once `tp` has caught up with it.
    ///
    /// By the FLOOR, not by the variant: what is retained is an open island
    /// (`Interval(k, MAX)`), because callers stamp arbitrary later time-points
    /// off it. Matching `TimePoint` alone would send every retained capability
    /// down the else branch and reset unconditionally.
    pub(crate) fn reset_if(self: &mut Self, tp: usize) {
        self.capas_opt = match self.capas_opt.take() {
            Some(cap) => match cap.time().bounds() {
                Some((lo, _)) if lo > tp => Some(cap),
                _ => None,
            },
            None => None,
        };
    }
}
