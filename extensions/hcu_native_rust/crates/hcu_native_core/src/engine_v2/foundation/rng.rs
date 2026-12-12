use std::collections::BTreeSet;

use super::error::EngineV2Error;
use super::ids::DecisionIdentity;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ArrivalDrawKindV1 {
    Interarrival,
    StateSwitch,
}

impl ArrivalDrawKindV1 {
    const fn tag(self) -> u64 {
        match self {
            Self::Interarrival => 0,
            Self::StateSwitch => 1,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ArrivalRandomKeyV1 {
    pub stream: u64,
    pub epoch: u64,
    pub kind: ArrivalDrawKindV1,
    pub draw: u64,
}

impl ArrivalRandomKeyV1 {
    pub const fn new(stream: u64, epoch: u64, kind: ArrivalDrawKindV1, draw: u64) -> Self {
        Self {
            stream,
            epoch,
            kind,
            draw,
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RandomKey {
    pub decision: DecisionIdentity,
    pub stream: u64,
    pub draw: u64,
}

impl RandomKey {
    pub fn new(decision: DecisionIdentity, stream: u64, draw: u64) -> Self {
        Self {
            decision,
            stream,
            draw,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum RandomAlgorithm {
    KeyedV1,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum RandomTranscriptAlgorithmV1 {
    KeyedV0,
    KeyedV1,
    Unsupported(u64),
}

impl From<RandomAlgorithm> for RandomTranscriptAlgorithmV1 {
    fn from(algorithm: RandomAlgorithm) -> Self {
        match algorithm {
            RandomAlgorithm::KeyedV1 => Self::KeyedV1,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RandomTranscriptEntryV1 {
    pub algorithm: RandomTranscriptAlgorithmV1,
    pub seed_authority: u64,
    pub key: RandomKey,
    pub result: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RandomTranscriptV1 {
    pub entries: Vec<RandomTranscriptEntryV1>,
}

impl RandomTranscriptV1 {
    pub fn from_oracle(
        oracle: &RandomOracle,
        expected_keys: &[RandomKey],
    ) -> Result<Self, EngineV2Error> {
        let mut keys = BTreeSet::new();
        let mut entries = Vec::with_capacity(expected_keys.len());
        for key in expected_keys {
            if !keys.insert(key.clone()) {
                return Err(EngineV2Error::RandomReplayDuplicateKey);
            }
            entries.push(RandomTranscriptEntryV1 {
                algorithm: oracle.algorithm.into(),
                seed_authority: oracle.seed_authority,
                key: key.clone(),
                result: oracle.draw_u64(key.clone()),
            });
        }
        Ok(Self { entries })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RandomOracle {
    algorithm: RandomAlgorithm,
    seed_authority: u64,
}

impl RandomOracle {
    pub fn new(algorithm: RandomAlgorithm, seed_authority: u64) -> Self {
        Self {
            algorithm,
            seed_authority,
        }
    }

    pub const fn algorithm(&self) -> RandomAlgorithm {
        self.algorithm
    }

    pub const fn seed_authority(&self) -> u64 {
        self.seed_authority
    }

    pub fn draw_u64(&self, key: RandomKey) -> u64 {
        keyed_u64(self.seed_authority, &key)
    }

    pub fn draw_unit53(&self, key: RandomKey) -> f64 {
        Self::unit53_from_u64(self.draw_u64(key))
    }

    pub fn draw_arrival_u64_v1(&self, key: ArrivalRandomKeyV1) -> u64 {
        keyed_arrival_u64_v1(self.seed_authority, key)
    }

    pub fn draw_arrival_unit53_v1(&self, key: ArrivalRandomKeyV1) -> f64 {
        Self::unit53_from_u64(self.draw_arrival_u64_v1(key))
    }

    pub fn verify_replay(
        &self,
        expected_keys: &[RandomKey],
        replay: &RandomTranscriptV1,
    ) -> Result<(), EngineV2Error> {
        let mut expected = BTreeSet::new();
        for key in expected_keys {
            if !expected.insert(key.clone()) {
                return Err(EngineV2Error::RandomReplayDuplicateKey);
            }
        }

        let mut replayed = BTreeSet::new();
        for entry in &replay.entries {
            if entry.algorithm != self.algorithm.into() {
                return Err(EngineV2Error::RandomReplayWrongAlgorithm);
            }
            if entry.seed_authority != self.seed_authority {
                return Err(EngineV2Error::RandomReplayWrongSeedAuthority);
            }
            if keyed_u64(entry.seed_authority, &entry.key) != entry.result {
                return Err(EngineV2Error::RandomReplayForgedResult);
            }
            if !replayed.insert(entry.key.clone()) {
                return Err(EngineV2Error::RandomReplayDuplicateKey);
            }
        }

        for key in &expected {
            if !replayed.contains(key) {
                return Err(EngineV2Error::RandomReplayMissingDraw);
            }
        }
        for key in &replayed {
            if !expected.contains(key) {
                return Err(EngineV2Error::RandomReplayExtraDraw);
            }
        }

        Ok(())
    }

    pub(crate) fn unit53_from_u64(result: u64) -> f64 {
        let significand = result >> 11;
        let midpoint = (significand as f64 + 0.5) * (1.0 / ((1_u64 << 53) as f64));
        // Round to the midpoint, then clamp the rounded result to the representable open interval.
        midpoint.clamp(2_f64.powi(-54), f64::from_bits(1.0_f64.to_bits() - 1))
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct DeterministicRng {
    seed: u64,
}

impl DeterministicRng {
    pub const fn new(seed: u64) -> Self {
        Self { seed }
    }

    pub fn sample_u64(self, key: RandomKey) -> u64 {
        keyed_u64(self.seed, &key)
    }

    pub fn sample_decision_u64(self, decision: &DecisionIdentity, draw: u64) -> u64 {
        self.sample_u64(RandomKey::new(decision.clone(), 0, draw))
    }
}

fn keyed_u64(seed_authority: u64, key: &RandomKey) -> u64 {
    let mut state = splitmix64(seed_authority ^ 0x4b45_5945_4456_3101);
    state = absorb(state, 1);
    for byte in key.decision.canonical_bytes() {
        state = absorb(state, u64::from(byte));
    }
    state = absorb(state, key.stream);
    absorb(state, key.draw)
}

fn keyed_arrival_u64_v1(seed_authority: u64, key: ArrivalRandomKeyV1) -> u64 {
    let mut state = splitmix64(seed_authority ^ 0x4152_5249_5641_4c31);
    state = absorb(state, 1);
    state = absorb(state, key.stream);
    state = absorb(state, key.epoch);
    state = absorb(state, key.kind.tag());
    absorb(state, key.draw)
}

fn absorb(state: u64, value: u64) -> u64 {
    splitmix64(state ^ value)
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[cfg(test)]
#[path = "../tests/foundation/rng.rs"]
mod tests;
