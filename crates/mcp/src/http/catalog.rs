//! A refresh owns its candidate. Completion returns an immutable value and
//! does not install it in any connection-wide current-catalog slot.
use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CatalogError {
    NotLoading,
    Incomplete,
    Tool(String),
    Cursor,
}

pub(crate) struct Candidate<T> {
    items: Vec<T>,
    names: BTreeSet<String>,
    cursors: BTreeSet<String>,
    loading: bool,
    last: bool,
}

impl<T> Default for Candidate<T> {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            names: BTreeSet::new(),
            cursors: BTreeSet::new(),
            loading: true,
            last: false,
        }
    }
}
impl<T> Candidate<T> {
    #[cfg(test)]
    pub(crate) fn loading(&self) -> bool {
        self.loading
    }
    #[cfg(test)]
    pub(crate) fn items(&self) -> &[T] {
        &self.items
    }
    pub(crate) fn page(
        &mut self,
        items: Vec<T>,
        cursor: Option<String>,
        name: impl Fn(&T) -> &str,
    ) -> Result<(), CatalogError> {
        if !self.loading || self.last {
            return Err(CatalogError::NotLoading);
        }
        if cursor
            .as_ref()
            .is_some_and(|c| !self.cursors.insert(c.clone()))
        {
            self.refuse();
            return Err(CatalogError::Cursor);
        }
        for item in &items {
            let n = name(item);
            if n.is_empty() || !self.names.insert(n.to_owned()) {
                let error = CatalogError::Tool(n.to_owned());
                self.refuse();
                return Err(error);
            }
        }
        self.items.extend(items);
        self.last = cursor.is_none();
        Ok(())
    }
    pub(crate) fn refuse(&mut self) {
        self.loading = false;
        self.items = Vec::new();
        self.names.clear();
        self.cursors.clear();
    }
    pub(crate) fn finish(mut self) -> Result<Arc<[T]>, CatalogError> {
        if !self.loading || !self.last {
            return Err(CatalogError::Incomplete);
        }
        Ok(std::mem::take(&mut self.items).into())
    }
}
