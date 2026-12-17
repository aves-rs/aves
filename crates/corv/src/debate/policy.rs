use super::types::{DebateMember, DebatePolicyCombinator, DebateRolePolicy, DebateRoleRule};

/// Evaluate explicit votes against the policy, returning distinct eligible backers.
pub(super) fn quorum_met(policy: &DebateRolePolicy, voters: &[(DebateMember, &[String])]) -> Option<Vec<DebateMember>> {
    let eligible = |member: &DebateMember, names: &[String], role_name: &str| {
        policy.roles.iter().any(|role| {
            role.name == role_name
                && match member {
                    DebateMember::User => role.includes_user,
                    DebateMember::Participant(_) => names.contains(&role.name),
                }
        })
    };

    let rule_met = |rule: &DebateRoleRule| {
        let mut counted: Vec<&DebateMember> = Vec::new();
        for (member, names) in voters {
            if eligible(member, names, &rule.role) && !counted.contains(&member) {
                counted.push(member);
            }
        }
        counted.len() >= rule.required as usize
    };

    let met = match policy.combinator {
        DebatePolicyCombinator::All => policy.rules.iter().all(rule_met),
        DebatePolicyCombinator::Any => policy.rules.iter().any(rule_met),
    };
    if !met {
        return None;
    }

    let mut backers = Vec::new();
    for (member, names) in voters {
        if policy
            .rules
            .iter()
            .any(|rule| eligible(member, names, &rule.role))
            && !backers.contains(member)
        {
            backers.push(member.clone());
        }
    }
    Some(backers)
}
