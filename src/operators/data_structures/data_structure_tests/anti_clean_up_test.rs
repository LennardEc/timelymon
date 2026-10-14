#[cfg(test)]
mod anti_clean_up_test {
    use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
    use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
        init_anti_sats_alpha, init_anti_sats_beta, AntiSatisfactionSequenceAlpha,
        AntiSatisfactionSequenceBeta,
    };
    use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::{
        AllElapsed, ElapsedUpTo,
    };
    use crate::operators::data_structures::types::CleanUp;
    use crate::types::TransmissionRange::{Multiple, Single};

    fn cleaner() -> RelationalStateCleaner {
        RelationalStateCleaner::init(0.1, 0.025)
    }

    // S18: trim-only clean-up (cut-off inside the first interval) must update
    // self.min so that later stats brackets and early exits see the real bound.
    #[test]
    fn alpha_trim_only_updates_min() {
        let mut alpha = init_anti_sats_alpha();
        let out = alpha.insert_alpha(vec![Multiple(5, 15)], AllElapsed);
        assert_eq!(out, vec![Multiple(5, 15)]);

        let mut st = cleaner();
        assert_eq!(alpha.clean_up_to(9, &mut st), CleanUp::Keep);
        assert_eq!(alpha.min_max_len(), (10, 15, 1));
    }

    #[test]
    fn beta_trim_only_updates_min() {
        let mut beta = init_anti_sats_beta();
        beta.insert_beta(vec![Multiple(5, 15)]);

        let mut st = cleaner();
        assert_eq!(beta.clean_up_to(9, &mut st), CleanUp::Keep);
        assert_eq!(beta.min_max_len(), (10, 15, 1));
    }

    #[test]
    fn alpha_partial_drain_updates_min() {
        let mut alpha = init_anti_sats_alpha();
        let _ = alpha.insert_alpha(vec![Single(2), Single(8)], AllElapsed);

        let mut st = cleaner();
        assert_eq!(alpha.clean_up_to(5, &mut st), CleanUp::Keep);
        assert_eq!(alpha.min_max_len(), (8, 8, 1));
    }

    // R7 soundness keystone: an alpha whose emitted satisfactions are all at
    // or below the cut-off but which still parks not-yet-elapsed alphas in its
    // stash must NOT report CleanUp — the operator-level retain would drop the
    // entry and the parked positions would never be emitted.
    #[test]
    fn alpha_full_clean_with_parked_stash_keeps_entry() {
        let mut alpha = init_anti_sats_alpha();
        // tp 5 is at or below the beta frontier: emitted immediately.
        let out = alpha.insert_alpha(vec![Single(5)], ElapsedUpTo(6));
        assert_eq!(out, vec![Single(5)]);
        // tp 100 is beyond the beta frontier: parked in the stash.
        let parked = alpha.insert_alpha(vec![Single(100)], ElapsedUpTo(6));
        assert!(parked.is_empty());

        let mut st = cleaner();
        // Frontier-derived cut-off 49: all satisfactions are below it, but the
        // parked alpha at 100 still needs this entry.
        assert_eq!(alpha.clean_up_to(49, &mut st), CleanUp::Keep);
        // The elapsed satisfactions were dropped anyway.
        assert_eq!(alpha.min_max_len(), (0, 0, 0));
        // The parked alpha is still released once the beta frontier passes it.
        let released = alpha.unpark_stashed_alphas(ElapsedUpTo(150));
        assert_eq!(released, vec![Single(100)]);
    }

    #[test]
    fn alpha_full_clean_with_empty_stash_reports_cleanup() {
        let mut alpha = init_anti_sats_alpha();
        let _ = alpha.insert_alpha(vec![Single(5)], AllElapsed);

        let mut st = cleaner();
        assert_eq!(alpha.clean_up_to(49, &mut st), CleanUp::CleanUp);
    }

    // A beta that is fully below the cut-off drains its state even though the
    // paired retain may keep the entry alive for the alpha half; the emptied
    // beta then passes alphas through unchanged, which is exactly what the
    // retained stale betas (all strictly below any future query) did before.
    #[test]
    fn beta_full_clean_drains_and_passes_alphas_through() {
        let mut beta = init_anti_sats_beta();
        beta.insert_beta(vec![Multiple(3, 7)]);

        let mut st = cleaner();
        assert_eq!(beta.clean_up_to(49, &mut st), CleanUp::CleanUp);
        assert_eq!(beta.min_max_len(), (0, 0, 0));
        assert_eq!(beta.anti_join(vec![Multiple(50, 52)]), vec![Multiple(50, 52)]);
    }

    // After a stash-preserving full clean, re-inserting and cleaning again with
    // an empty stash ends in CleanUp — entries do not linger forever.
    #[test]
    fn alpha_survives_then_cleans_up_after_unpark() {
        let mut alpha = init_anti_sats_alpha();
        let _ = alpha.insert_alpha(vec![Single(5)], ElapsedUpTo(6));
        let _ = alpha.insert_alpha(vec![Single(100)], ElapsedUpTo(6));

        let mut st = cleaner();
        assert_eq!(alpha.clean_up_to(49, &mut st), CleanUp::Keep);
        let released = alpha.unpark_stashed_alphas(AllElapsed);
        assert_eq!(released, vec![Single(100)]);
        assert_eq!(alpha.clean_up_to(120, &mut st), CleanUp::CleanUp);
    }
    // The equal-attribute anti-join keeps both halves of a key in one entry
    // and drops it only when both answer CleanUp. A half that never received
    // anything used to answer Keep, so a key seen on one side only stayed for
    // good, and every frontier advance walked it again.
    #[test]
    fn empty_alpha_half_answers_clean_up() {
        let mut alpha = init_anti_sats_alpha();
        let mut st = cleaner();
        assert_eq!(alpha.clean_up_to(0, &mut st), CleanUp::CleanUp);
        assert_eq!(alpha.clean_up_to(49, &mut st), CleanUp::CleanUp);
    }

    #[test]
    fn empty_beta_half_answers_clean_up() {
        let mut beta = init_anti_sats_beta();
        let mut st = cleaner();
        assert_eq!(beta.clean_up_to(0, &mut st), CleanUp::CleanUp);
        assert_eq!(beta.clean_up_to(49, &mut st), CleanUp::CleanUp);
    }

    // An alpha half that has only parked alphas still owes them.
    #[test]
    fn alpha_half_with_only_parked_alphas_keeps_entry() {
        let mut alpha = init_anti_sats_alpha();
        assert!(alpha.insert_alpha(vec![Single(100)], ElapsedUpTo(6)).is_empty());
        let mut st = cleaner();
        assert_eq!(alpha.clean_up_to(49, &mut st), CleanUp::Keep);
        assert_eq!(alpha.unpark_stashed_alphas(ElapsedUpTo(150)), vec![Single(100)]);
    }

    // A beta half with a beta above the cut-off still excludes a later alpha.
    #[test]
    fn beta_half_above_the_cut_keeps_entry() {
        let mut beta = init_anti_sats_beta();
        beta.insert_beta(vec![Single(60)]);
        let mut st = cleaner();
        assert_eq!(beta.clean_up_to(49, &mut st), CleanUp::Keep);
        assert_eq!(beta.anti_join(vec![Multiple(59, 61)]), vec![Single(59), Single(61)]);
    }
}
