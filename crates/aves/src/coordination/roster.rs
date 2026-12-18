//! Exact deterministic validator weights from committed member allocations.

use std::collections::BTreeSet;

use num_integer::Integer;

use super::abci::CommittedState;
use super::application::ValidatorInputs;
use super::types::{ChainHalted, CoordinationError, EffectiveValidator, PublicKey};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RosterOutcome {
    Validators(Vec<(PublicKey, u64)>),
    NoEligibleValidators,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RosterError {
    InvalidAllocation,
    Overflow,
}

/// Computes a canonical roster from application-provided eligible allocations.
pub fn roster_from_inputs(inputs: &ValidatorInputs) -> Result<Option<Vec<(PublicKey, u64)>>, CoordinationError> {
    let mut initial = inputs.initial_roster.clone();
    initial.sort_by_key(|(key, _)| *key);
    if inputs.fractions.is_empty() {
        if initial.is_empty() {
            return Ok(None);
        }
        let mut keys = BTreeSet::new();
        let mut total = 0_u64;
        for (key, weight) in &initial {
            if *weight == 0 || !keys.insert(*key) {
                return Err(CoordinationError::InvalidValidatorSet);
            }
            total = total
                .checked_add(*weight)
                .ok_or(CoordinationError::InvalidValidatorSet)?;
        }
        if total > u64::MAX / 3 {
            return Err(CoordinationError::InvalidValidatorSet);
        }
        return Ok(Some(initial));
    }
    let mut fractions = inputs.fractions.clone();
    fractions.extend(
        initial
            .iter()
            .map(|(key, weight)| (*key, u128::from(*weight), 1)),
    );
    fractions.sort_by_key(|(key, _, _)| *key);
    match normalize(fractions).map_err(|_| CoordinationError::InvalidValidatorSet)? {
        RosterOutcome::Validators(roster) => Ok(Some(roster)),
        RosterOutcome::NoEligibleValidators => Ok(None),
    }
}

/// Records the roster effective after a committed height, preserving older heights.
pub(super) fn record_next_roster(
    state: &mut CommittedState,
    height: u64,
    inputs: &ValidatorInputs,
) -> Result<(), RosterError> {
    let next = height.checked_add(1).ok_or(RosterError::Overflow)?;
    let roster = roster_from_inputs(inputs)
        .ok()
        .flatten()
        .unwrap_or_default();
    let mut owners = Vec::with_capacity(roster.len());
    for (key, _) in &roster {
        let mut matching = inputs
            .owners
            .iter()
            .filter(|(owner_key, _)| owner_key == key);
        let owner = matching.next().ok_or(RosterError::InvalidAllocation)?.1;
        if matching.next().is_some() {
            return Err(RosterError::InvalidAllocation);
        }
        owners.push((*key, owner));
    }
    state.roster_owners.insert(next, owners);
    state.roster_history.insert(next, roster);
    Ok(())
}

/// Reads the stored roster and its ownership at one exact height.
pub(super) fn effective_roster(
    state: &CommittedState,
    requested: Option<u64>,
) -> Result<(u64, Vec<EffectiveValidator>, Option<ChainHalted>), CoordinationError> {
    let current = state
        .height
        .0
        .checked_add(1)
        .ok_or(CoordinationError::InvalidValidatorSet)?;
    let height = requested.unwrap_or(current);
    let roster = state
        .roster_history
        .get(&height)
        .ok_or(CoordinationError::RosterHeightUnavailable { height })?;
    let owners = state
        .roster_owners
        .get(&height)
        .ok_or(CoordinationError::RosterHeightUnavailable { height })?;
    if owners.len() != roster.len() {
        return Err(CoordinationError::RosterHeightUnavailable { height });
    }
    let validators = roster
        .iter()
        .zip(owners)
        .map(|((key, power), (owner_key, member))| {
            if key != owner_key {
                return Err(CoordinationError::RosterHeightUnavailable { height });
            }
            Ok(EffectiveValidator {
                machine_key: *key,
                voting_power: *power,
                member: *member,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let halted = state
        .roster_history
        .get(&current)
        .filter(|roster| roster.is_empty())
        .map(|_| ChainHalted::NoEligibleValidators);
    Ok((height, validators, halted))
}

fn normalize(fractions: Vec<(PublicKey, u128, u128)>) -> Result<RosterOutcome, RosterError> {
    if fractions.is_empty() {
        return Ok(RosterOutcome::NoEligibleValidators);
    }
    let mut denominator = 1_u128;
    let mut keys = BTreeSet::new();
    for (key, numerator, divisor) in &fractions {
        if *numerator == 0 || *divisor == 0 || !keys.insert(*key) {
            return Err(RosterError::InvalidAllocation);
        }
        let weight = *numerator / *divisor;
        if weight > u128::from(u64::MAX / 3) || (weight == u128::from(u64::MAX / 3) && *numerator % *divisor != 0) {
            return Err(RosterError::Overflow);
        }
        let reduced = *divisor / numerator.gcd(divisor);
        (denominator / denominator.gcd(&reduced))
            .checked_mul(reduced)
            .ok_or(RosterError::Overflow)?;
        denominator = denominator.lcm(&reduced);
    }
    let mut weights = Vec::with_capacity(fractions.len());
    let mut factor = 0;
    for (key, numerator, divisor) in fractions {
        let gcd = numerator.gcd(&divisor);
        let weight = (numerator / gcd)
            .checked_mul(denominator / (divisor / gcd))
            .ok_or(RosterError::Overflow)?;
        factor = factor.gcd(&weight);
        weights.push((key, weight));
    }
    let mut total = 0_u64;
    let mut roster = Vec::with_capacity(weights.len());
    for (key, weight) in weights {
        let weight = u64::try_from(weight / factor).map_err(|_| RosterError::Overflow)?;
        total = total.checked_add(weight).ok_or(RosterError::Overflow)?;
        roster.push((key, weight));
    }
    if total > u64::MAX / 3 {
        return Err(RosterError::Overflow);
    }
    Ok(RosterOutcome::Validators(roster))
}

#[cfg(test)]
mod tests {
    use super::{
        CommittedState, CoordinationError, PublicKey, ValidatorInputs, record_next_roster, roster_from_inputs,
    };
    use crate::coordination::types::UserId;

    #[test]
    fn changes_take_effect_next_height_and_history_is_retained() {
        let mut state = CommittedState::default();
        let mut inputs = ValidatorInputs {
            fractions: vec![(PublicKey([1; 32]), 3, 1), (PublicKey([2; 32]), 5, 1)],
            owners: vec![
                (PublicKey([1; 32]), UserId([1; 32])),
                (PublicKey([2; 32]), UserId([2; 32])),
            ],
            ..ValidatorInputs::default()
        };
        record_next_roster(&mut state, 0, &inputs).unwrap();
        let old = state.roster_history[&1].clone();
        inputs.fractions[1].1 = 7;
        record_next_roster(&mut state, 1, &inputs).unwrap();
        assert_eq!(state.roster_history[&1], old);
        assert_eq!(
            state.roster_history[&2],
            vec![(PublicKey([1; 32]), 3), (PublicKey([2; 32]), 7)]
        );
    }

    #[test]
    fn exact_common_denominator_and_reduction() {
        let inputs = ValidatorInputs {
            fractions: vec![
                (PublicKey([1; 32]), 3, 3),
                (PublicKey([2; 32]), 6, 3),
                (PublicKey([3; 32]), 5, 3),
                (PublicKey([4; 32]), 10, 3),
            ],
            ..ValidatorInputs::default()
        };
        assert_eq!(
            roster_from_inputs(&inputs).unwrap(),
            Some(vec![
                (PublicKey([1; 32]), 3),
                (PublicKey([2; 32]), 6),
                (PublicKey([3; 32]), 5),
                (PublicKey([4; 32]), 10)
            ])
        );
    }

    #[test]
    fn rejects_duplicates_and_overflow() {
        let key = PublicKey([1; 32]);
        let mut inputs = ValidatorInputs {
            fractions: vec![(key, 1, 1), (key, 1, 1)],
            ..ValidatorInputs::default()
        };
        assert!(matches!(
            roster_from_inputs(&inputs),
            Err(CoordinationError::InvalidValidatorSet)
        ));
        inputs.fractions = vec![(key, u128::MAX, 1)];
        assert!(matches!(
            roster_from_inputs(&inputs),
            Err(CoordinationError::InvalidValidatorSet)
        ));
    }
}
