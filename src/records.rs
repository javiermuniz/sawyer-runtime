//! Immutable checkpoint records. Cloning a candidate shares payloads; editing a
//! record detaches only that record. Serialization keeps the original JSON.
use crate::protocol::{ControlKind, ControlRecord, Message};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{
    ops::Deref,
    sync::{Arc, OnceLock},
};

pub type Iter<'a, T> = std::iter::Map<std::slice::Iter<'a, Record<T>>, fn(&'a Record<T>) -> &'a T>;

pub struct Record<T>(Storage<T>);

enum Storage<T> {
    Owned(Arc<T>),
    Input(Arc<Input<T>>),
}

// The control owns the message. Only an explicit request for an independent
// Arc needs a copy. The function pointers keep Record<T> free of trait bounds.
struct Input<T> {
    control: Arc<ControlRecord>,
    read: fn(&ControlRecord) -> &T,
    copy: fn(&T) -> T,
    arc: OnceLock<Arc<T>>,
}

impl Record<Message> {
    pub(crate) fn input_owner(&self) -> Option<&ControlRecord> {
        match &self.0 {
            Storage::Owned(_) => None,
            Storage::Input(input) => Some(&input.control),
        }
    }
}

impl Record<ControlRecord> {
    pub(crate) fn applied_input(&self) -> Option<Record<Message>> {
        if !self.applied
            || !matches!(
                self.kind,
                ControlKind::Steer(_) | ControlKind::FollowUp(_) | ControlKind::Observation(_)
            )
        {
            return None;
        }
        Some(Record(Storage::Input(Arc::new(Input {
            control: self.as_arc().clone(),
            read: |c| match &c.kind {
                ControlKind::Steer(m) | ControlKind::FollowUp(m) | ControlKind::Observation(m) => m,
                _ => unreachable!("the input owns an immutable message control"),
            },
            copy: Message::clone,
            arc: OnceLock::new(),
        }))))
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for Record<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Record").field(&**self).finish()
    }
}

impl<T> Clone for Record<T> {
    fn clone(&self) -> Self {
        Self(match &self.0 {
            Storage::Owned(v) => Storage::Owned(v.clone()),
            Storage::Input(v) => Storage::Input(v.clone()),
        })
    }
}
impl<T> From<T> for Record<T> {
    fn from(value: T) -> Self {
        Self::from_arc(Arc::new(value))
    }
}
impl<T> Deref for Record<T> {
    type Target = T;
    fn deref(&self) -> &T {
        match &self.0 {
            Storage::Owned(v) => v,
            Storage::Input(v) => (v.read)(&v.control),
        }
    }
}
impl<T: Clone> std::ops::DerefMut for Record<T> {
    fn deref_mut(&mut self) -> &mut T {
        if let Storage::Input(v) = &self.0 {
            *self = Self::from((v.read)(&v.control).clone());
        }
        let Storage::Owned(v) = &mut self.0 else {
            unreachable!()
        };
        Arc::make_mut(v)
    }
}
impl<T: PartialEq> PartialEq for Record<T> {
    fn eq(&self, other: &Self) -> bool {
        self.ptr_eq(other) || **self == **other
    }
}
impl<T: Eq> Eq for Record<T> {}
impl<T: PartialEq> PartialEq<T> for Record<T> {
    fn eq(&self, other: &T) -> bool {
        &**self == other
    }
}
impl<T: Serialize> Serialize for Record<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (**self).serialize(serializer)
    }
}
impl<'de, T: Deserialize<'de>> Deserialize<'de> for Record<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::deserialize(deserializer).map(Self::from)
    }
}
impl<T> Record<T> {
    pub fn from_arc(value: Arc<T>) -> Self {
        Self(Storage::Owned(value))
    }
    /// A message that shares its control allocates a separate Arc on the first call.
    pub fn as_arc(&self) -> &Arc<T> {
        match &self.0 {
            Storage::Owned(v) => v,
            Storage::Input(v) => v.arc.get_or_init(|| Arc::new((v.copy)(self))),
        }
    }
    pub fn ptr_eq(&self, other: &Self) -> bool {
        std::ptr::eq(&**self, &**other)
    }
}
impl<T: Clone> Record<T> {
    pub fn into_inner(self) -> T {
        match self.0 {
            Storage::Owned(v) => Arc::unwrap_or_clone(v),
            Storage::Input(v) => (v.read)(&v.control).clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Records<T>(Vec<Record<T>>);

impl<T> Default for Records<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}
impl<T> Records<T> {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn push(&mut self, value: T) {
        self.0.push(value.into());
    }
    pub fn insert(&mut self, index: usize, value: T) {
        self.0.insert(index, value.into());
    }
    pub fn reverse(&mut self) {
        self.0.reverse();
    }
    pub fn clear(&mut self) {
        self.0.clear();
    }
    pub fn truncate(&mut self, length: usize) {
        self.0.truncate(length);
    }
    pub fn get(&self, index: usize) -> Option<&T> {
        self.0.get(index).map(Deref::deref)
    }
    pub fn first(&self) -> Option<&T> {
        self.0.first().map(Deref::deref)
    }
    pub fn last(&self) -> Option<&T> {
        self.0.last().map(Deref::deref)
    }
    pub fn iter(&self) -> Iter<'_, T> {
        self.0.iter().map(Deref::deref)
    }
    /// For sharing a frozen view or finding changed positions without visiting
    /// payload bytes. Mutation remains copy-on-write through `Record`.
    pub(crate) fn replace_shared(&mut self, index: usize, value: Record<T>) {
        if index == self.0.len() {
            self.0.push(value);
        } else {
            self.0[index] = value;
        }
    }
    pub fn records(&self) -> &[Record<T>] {
        &self.0
    }
    pub(crate) fn records_mut(&mut self) -> &mut [Record<T>] {
        &mut self.0
    }
    pub fn extend_shared(&mut self, values: &[Record<T>]) {
        self.0.extend_from_slice(values);
    }
    pub fn retain(&mut self, mut keep: impl FnMut(&T) -> bool) {
        self.0.retain(|value| keep(value));
    }
}
impl<T: PartialEq> Records<T> {
    pub fn contains(&self, value: &T) -> bool {
        self.iter().any(|v| v == value)
    }
}
impl<T: Clone> Records<T> {
    pub fn to_vec(&self) -> Vec<T> {
        self.iter().cloned().collect()
    }
    pub fn pop(&mut self) -> Option<T> {
        self.0.pop().map(Record::into_inner)
    }
    pub fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        self.0.get_mut(index).map(|value| &mut **value)
    }
    pub fn last_mut(&mut self) -> Option<&mut T> {
        self.0.last_mut().map(|value| &mut **value)
    }
    /// Filter before detaching, so unchanged history is never copied merely
    /// because a transition searches it for a current record.
    pub fn select_mut(
        &mut self,
        mut select: impl FnMut(&T) -> bool,
    ) -> impl Iterator<Item = &mut T> {
        self.0
            .iter_mut()
            .filter(move |value| select(value))
            .map(|value| &mut **value)
    }
}
impl<T> From<Vec<T>> for Records<T> {
    fn from(values: Vec<T>) -> Self {
        values.into_iter().collect()
    }
}
impl<T> FromIterator<T> for Records<T> {
    fn from_iter<I: IntoIterator<Item = T>>(values: I) -> Self {
        Self(values.into_iter().map(Record::from).collect())
    }
}
impl<T> Extend<T> for Records<T> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, values: I) {
        self.0.extend(values.into_iter().map(Record::from));
    }
}
impl<T> std::ops::Index<usize> for Records<T> {
    type Output = T;
    fn index(&self, index: usize) -> &T {
        &self.0[index]
    }
}
impl<T: Clone> std::ops::IndexMut<usize> for Records<T> {
    fn index_mut(&mut self, index: usize) -> &mut T {
        &mut self.0[index]
    }
}
macro_rules! range_index {
    ($($range:ty),*) => {$(
        impl<T> std::ops::Index<$range> for Records<T> {
            type Output = [Record<T>];
            fn index(&self, range: $range) -> &Self::Output { &self.0[range] }
        }
    )*};
}
range_index!(
    std::ops::Range<usize>,
    std::ops::RangeFrom<usize>,
    std::ops::RangeTo<usize>,
    std::ops::RangeFull,
    std::ops::RangeInclusive<usize>,
    std::ops::RangeToInclusive<usize>
);
impl<T: PartialEq> PartialEq<Vec<T>> for Records<T> {
    fn eq(&self, other: &Vec<T>) -> bool {
        self.iter().eq(other.iter())
    }
}
impl<T: PartialEq> PartialEq<Records<T>> for [Record<T>] {
    fn eq(&self, other: &Records<T>) -> bool {
        self == other.records()
    }
}
impl<'a, T> IntoIterator for &'a Records<T> {
    type Item = &'a T;
    type IntoIter = Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter().map(Deref::deref)
    }
}
impl<T: Clone> IntoIterator for Records<T> {
    type Item = T;
    type IntoIter = std::iter::Map<std::vec::IntoIter<Record<T>>, fn(Record<T>) -> T>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter().map(Record::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn prop_shared_mutation_preserves_original(values in prop::collection::vec(".{0,60}", 1..30), selected in 0usize..30) {
            let original: Records<String> = values.clone().into();
            let mut next = original.clone();
            let index = selected % values.len();
            next[index].push('!');
            prop_assert_eq!(original.iter().cloned().collect::<Vec<_>>(), values.clone());
            for i in 0..values.len() {
                prop_assert_eq!(original.records()[i].ptr_eq(&next.records()[i]), i != index);
            }
            let mut expected = values;
            expected[index].push('!');
            prop_assert_eq!(next.iter().cloned().collect::<Vec<_>>(), expected);
        }
        #[test]
        fn prop_wire_format_is_plain_array(values in prop::collection::vec(".{0,60}", 0..30)) {
            let records: Records<String> = values.clone().into();
            let bytes = serde_json::to_vec(&records).unwrap();
            prop_assert_eq!(&bytes, &serde_json::to_vec(&values).unwrap());
            prop_assert_eq!(serde_json::from_slice::<Records<String>>(&bytes).unwrap(), records);
        }
    }

    #[test]
    fn selection_and_frozen_range_copy_no_unchanged_payload() {
        let original: Records<String> = vec!["large".repeat(1000), "change".into()].into();
        let mut next = original.clone();
        for value in next.select_mut(|value| value == "change") {
            value.push('!');
        }
        let mut frozen = Records::new();
        frozen.extend_shared(&next.records()[..1]);
        assert!(original.records()[0].ptr_eq(&next.records()[0]));
        assert!(original.records()[0].ptr_eq(&frozen.records()[0]));
        assert_eq!(original[1], "change");
    }
}
