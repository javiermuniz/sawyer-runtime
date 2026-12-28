use super::*;

impl Records<ToolRecord> {
    pub(super) fn model_call(&self, dispatch: &OperationId) -> Option<&ToolRecord> {
        self.iter()
            .find(|tool| tool.execution.as_ref() == Some(dispatch))
    }

    pub(super) fn parent_call(&self, parent: &OperationId) -> Option<Id> {
        self.model_call(parent).map(|tool| tool.call.id.clone())
    }
}

fn open<R: CallRecord>(records: &Records<R>) -> impl Iterator<Item = OpenDispatch<'_>> {
    records.iter().filter_map(|record| {
        let (dispatch, unknown) = match record.step() {
            Step::Running(dispatch) => (dispatch, None),
            Step::Uncertain(dispatch, reason) => (dispatch, Some(reason)),
            _ => return None,
        };
        Some(OpenDispatch {
            dispatch,
            unknown,
            parent: record.parent(),
        })
    })
}

pub(crate) fn open_dispatches<'a>(
    tools: &'a Records<ToolRecord>,
    nested: &'a Records<NestedRecord>,
) -> impl Iterator<Item = OpenDispatch<'a>> {
    open(tools).chain(open(nested))
}

pub(super) fn unknown_calls<'a>(
    tools: &'a Records<ToolRecord>,
    nested: &'a Records<NestedRecord>,
) -> impl Iterator<Item = UnknownRecord> + 'a {
    open_dispatches(tools, nested).filter_map(|open| {
        Some(UnknownRecord {
            dispatch: open.dispatch.clone(),
            reason: open.unknown?.into(),
            parent: open.parent.and_then(|parent| tools.parent_call(parent)),
        })
    })
}

impl EventLog<'_> {
    pub(super) fn suppress_stale_of<R: CallRecord>(
        &mut self,
        records: &mut Records<R>,
        round: u64,
        cause: &mut impl FnMut(u64) -> SuppressionCause,
        parent: impl Fn(&R) -> Option<Id>,
    ) {
        let epoch = self.epoch;
        for record in records.select_mut(|record| {
            record.round() == round && record.epoch() != epoch && record.step().is_unstarted()
        }) {
            self.suppress(record, cause(record.epoch()), parent(record));
        }
    }

    pub(super) fn suppress_unstarted_nested<'a>(
        &mut self,
        records: impl Iterator<Item = &'a mut Record<NestedRecord>>,
        parent: &OperationId,
        parent_call: Option<Id>,
        cause: &SuppressionCause,
    ) {
        for nested in records.filter(|n| n.parent == *parent && n.state.is_unstarted()) {
            self.suppress(&mut **nested, cause.clone(), parent_call.clone());
        }
    }

    /// A restart never replays a dispatch. Each running call gets an unknown result.
    pub(super) fn lose_running<R: CallRecord>(
        &mut self,
        records: &mut Records<R>,
        parent: impl Fn(&R) -> Option<Id>,
    ) {
        for record in records.select_mut(|record| matches!(record.step(), Step::Running(_))) {
            self.uncertain(
                record,
                "restart after dispatch intent without durable result".into(),
                parent(record),
            );
        }
    }
}
