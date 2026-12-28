#![allow(dead_code)]
use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect},
    conformance::calls::Steps,
    protocol::{Error, OwnerToken},
};
use std::ops::{Deref, DerefMut};

/// Raw reducer fixtures retain the token actually returned by claim. They do
/// not manufacture an owner from checkpoint fields or copy scheduling logic.
#[derive(Clone, Debug, PartialEq)]
pub struct OwnedCheckpoint {
    pub state: Checkpoint,
    owner: Option<OwnerToken>,
}
impl From<Checkpoint> for OwnedCheckpoint {
    fn from(state: Checkpoint) -> Self {
        Self { state, owner: None }
    }
}
impl Deref for OwnedCheckpoint {
    type Target = Checkpoint;
    fn deref(&self) -> &Checkpoint {
        &self.state
    }
}
impl DerefMut for OwnedCheckpoint {
    fn deref_mut(&mut self) -> &mut Checkpoint {
        &mut self.state
    }
}
impl OwnedCheckpoint {
    pub fn into_inner(self) -> Checkpoint {
        self.state
    }
    pub fn token(&mut self) -> Result<OwnerToken, Error> {
        self.claim()?;
        self.owner.clone().ok_or(Error::StaleOwner)
    }
    fn claim(&mut self) -> Result<(), Error> {
        if !self.state.owner_active {
            self.owner = Some(self.state.claim_owner()?);
        }
        Ok(())
    }
}
impl Steps for OwnedCheckpoint {
    fn advance(&mut self) -> Effect {
        step(self).unwrap()
    }
    fn apply<T>(&mut self, transition: impl FnOnce(&mut Checkpoint) -> Result<T, Error>) -> T {
        transition(&mut self.state).unwrap()
    }
}
pub fn step(state: &mut OwnedCheckpoint) -> Result<Effect, Error> {
    state.claim()?;
    state
        .state
        .advance(state.owner.as_ref().ok_or(Error::StaleOwner)?)
}
pub fn successor(state: &mut OwnedCheckpoint) -> Result<bool, Error> {
    state.claim()?;
    state
        .state
        .start_successor(state.owner.as_mut().ok_or(Error::StaleOwner)?)
}
