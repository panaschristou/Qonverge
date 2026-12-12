#[cfg(test)]
use super::record_structural_recurrence_footprint;
use super::{Arc, CanonicalSignatureSink, EngineV2Error, RetirementNode, SparseRetirementSet};

impl SparseRetirementSet {
    pub(crate) fn new(len: u64) -> Result<Self, EngineV2Error> {
        if len == 0 {
            return Err(retirement_validation("retirement domain must not be empty"));
        }
        Ok(Self {
            len,
            retired: 0,
            root: None,
        })
    }

    pub(crate) const fn len(&self) -> u64 {
        self.len
    }

    pub(crate) const fn retired_len(&self) -> u64 {
        self.retired
    }

    #[cfg(test)]
    pub(crate) const fn live_len(&self) -> u64 {
        self.len - self.retired
    }

    pub(crate) fn is_retired(&self, ordinal: u64) -> Result<bool, EngineV2Error> {
        self.validate_ordinal(ordinal)?;
        Ok(is_retired_node(self.root.as_deref(), 0, self.len, ordinal))
    }

    pub(crate) fn retire(&self, ordinal: u64) -> Result<Self, EngineV2Error> {
        self.validate_ordinal(ordinal)?;
        if self.is_retired(ordinal)? {
            return Err(retirement_validation(
                "retirement ordinal is already retired",
            ));
        }
        let root = retire_node(self.root.as_deref(), 0, self.len, ordinal)?;
        let retired = self
            .retired
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("retirement cardinality"))?;
        Ok(Self {
            len: self.len,
            retired,
            root,
        })
    }

    pub(crate) fn retire_range(&self, offset: u64, len: u64) -> Result<Self, EngineV2Error> {
        let end = self.checked_range_end(offset, len, "retirement range")?;
        if len == 0 {
            return Ok(self.clone());
        }
        if self.retired_in_range(offset, len)? != 0 {
            return Err(retirement_validation(
                "retirement range overlaps an already retired ordinal",
            ));
        }
        let root = retire_range_node(self.root.clone(), 0, self.len, offset, end);
        let retired = self
            .retired
            .checked_add(len)
            .ok_or(EngineV2Error::IdentityOverflow("retirement cardinality"))?;
        Ok(Self {
            len: self.len,
            retired,
            root,
        })
    }

    pub(crate) fn first_live_at_or_after(&self, ordinal: u64) -> Option<u64> {
        (ordinal < self.len)
            .then(|| first_live_node(self.root.as_deref(), 0, self.len, ordinal))
            .flatten()
    }

    #[cfg(test)]
    pub(crate) fn last_live_at_or_before(&self, ordinal: u64) -> Option<u64> {
        last_live_node(self.root.as_deref(), 0, self.len, ordinal.min(self.len - 1))
    }

    pub(crate) fn retired_in_range(&self, offset: u64, len: u64) -> Result<u64, EngineV2Error> {
        let end = self.checked_range_end(offset, len, "retirement range")?;
        Ok(count_retired_node(
            self.root.as_deref(),
            0,
            self.len,
            offset,
            end,
        ))
    }

    #[cfg(test)]
    pub(crate) fn slice(&self, offset: u64, len: u64) -> Result<Self, EngineV2Error> {
        if len == 0 {
            return Err(retirement_validation("retirement slice must not be empty"));
        }
        let end = self.checked_range_end(offset, len, "retirement slice")?;
        let mut root = None;
        project_slice_node(
            self.root.as_deref(),
            0,
            self.len,
            offset,
            end,
            &mut root,
            len,
        );
        let retired = node_retired(root.as_deref(), len);
        Ok(Self { len, retired, root })
    }

    #[cfg(test)]
    pub(crate) fn classify_single_retirement(&self, after: &Self) -> Result<u64, EngineV2Error> {
        if self.len != after.len || after.retired != self.retired.saturating_add(1) {
            return Err(retirement_invariant(
                "retirement edit does not add exactly one ordinal",
            ));
        }
        let ordinal = find_added_ordinal(after.root.as_deref(), 0, self.len, self)
            .ok_or_else(|| retirement_invariant("retirement edit has no newly retired ordinal"))?;
        if self.retire(ordinal)? != *after {
            return Err(retirement_invariant(
                "retirement edit changes more than one ordinal",
            ));
        }
        Ok(ordinal)
    }

    pub(crate) fn classify_retirement_range(
        &self,
        after: &Self,
    ) -> Result<(u64, u64), EngineV2Error> {
        let len = after
            .retired
            .checked_sub(self.retired)
            .filter(|len| *len > 0)
            .ok_or_else(|| retirement_invariant("retirement edit does not add a nonempty range"))?;
        if self.len != after.len {
            return Err(retirement_invariant(
                "retirement range edit changes its immutable domain",
            ));
        }
        let offset = find_added_ordinal(after.root.as_deref(), 0, self.len, self)
            .ok_or_else(|| retirement_invariant("retirement edit has no newly retired ordinal"))?;
        let projected = self.retire_range(offset, len).map_err(|_| {
            retirement_invariant("retirement edit does not add one contiguous live range")
        })?;
        if projected != *after {
            return Err(retirement_invariant(
                "retirement edit changes a disjoint or noncanonical ordinal set",
            ));
        }
        Ok((offset, len))
    }

    pub(crate) fn normalized_signature(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.encode_signature(&mut bytes)
            .expect("Vec-backed retirement signatures are infallible");
        bytes
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"SRS1")?;
        sink.write_u64(self.len)?;
        sink.write_u64(self.retired)?;
        encode_node_signature(self.root.as_deref(), sink)
    }

    pub(super) fn validate_ordinal(&self, ordinal: u64) -> Result<(), EngineV2Error> {
        if ordinal >= self.len {
            return Err(retirement_validation(
                "retirement ordinal is outside the domain",
            ));
        }
        Ok(())
    }

    pub(super) fn checked_range_end(
        &self,
        offset: u64,
        len: u64,
        authority: &'static str,
    ) -> Result<u64, EngineV2Error> {
        let end = offset
            .checked_add(len)
            .ok_or(EngineV2Error::IdentityOverflow(authority))?;
        if end > self.len {
            return Err(retirement_validation(
                "retirement range is outside the domain",
            ));
        }
        Ok(end)
    }

    pub(super) fn resident_node_count(&self) -> usize {
        node_count(self.root.as_deref())
    }

    pub(super) fn validate_full(&self) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_structural_recurrence_footprint(|footprint| {
            footprint.full_sparse_validations += 1;
        });
        let (retired, resident_nodes) =
            validate_retirement_node(self.root.as_deref(), 0, self.len)?;
        if self.len == 0 || self.retired > self.len || retired != self.retired {
            return Err(retirement_invariant(
                "retirement tree cardinality diverges from its canonical root",
            ));
        }
        if resident_nodes != self.resident_node_count() {
            return Err(retirement_invariant(
                "retirement tree resident-node counter diverges from its canonical root",
            ));
        }
        Ok(())
    }
}
fn validate_retirement_node(
    node: Option<&RetirementNode>,
    start: u64,
    end: u64,
) -> Result<(u64, usize), EngineV2Error> {
    let span = end
        .checked_sub(start)
        .filter(|span| *span > 0)
        .ok_or_else(|| retirement_invariant("retirement tree has an empty domain"))?;
    match node {
        None => Ok((0, 0)),
        Some(RetirementNode::Full) => Ok((span, 1)),
        Some(RetirementNode::Branch {
            retired,
            resident_nodes,
            left,
            right,
        }) => {
            if span == 1 {
                return Err(retirement_invariant(
                    "retirement tree branches below a singleton domain",
                ));
            }
            let midpoint = start + span / 2;
            let (left_retired, left_nodes) =
                validate_retirement_node(left.as_deref(), start, midpoint)?;
            let (right_retired, right_nodes) =
                validate_retirement_node(right.as_deref(), midpoint, end)?;
            let expected =
                left_retired
                    .checked_add(right_retired)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "retirement tree cardinality",
                    ))?;
            let expected_nodes = left_nodes
                .checked_add(right_nodes)
                .and_then(|nodes| nodes.checked_add(1))
                .ok_or(EngineV2Error::IdentityOverflow(
                    "retirement tree resident nodes",
                ))?;
            if expected != *retired
                || expected_nodes != *resident_nodes
                || expected == 0
                || expected == span
            {
                return Err(retirement_invariant(
                    "retirement tree contains a noncanonical branch",
                ));
            }
            Ok((expected, expected_nodes))
        }
    }
}

fn retire_node(
    node: Option<&RetirementNode>,
    start: u64,
    end: u64,
    ordinal: u64,
) -> Result<Option<Arc<RetirementNode>>, EngineV2Error> {
    if matches!(node, Some(RetirementNode::Full)) {
        return Err(retirement_validation(
            "retirement ordinal is already retired",
        ));
    }
    if end - start == 1 {
        return Ok(Some(Arc::new(RetirementNode::Full)));
    }

    let midpoint = start + (end - start) / 2;
    let (mut left, mut right) = match node {
        Some(RetirementNode::Branch { left, right, .. }) => (
            left.as_ref().map(Arc::clone),
            right.as_ref().map(Arc::clone),
        ),
        None => (None, None),
        Some(RetirementNode::Full) => unreachable!("full retirement handled above"),
    };
    if ordinal < midpoint {
        left = retire_node(left.as_deref(), start, midpoint, ordinal)?;
    } else {
        right = retire_node(right.as_deref(), midpoint, end, ordinal)?;
    }
    Ok(canonical_branch(
        left,
        right,
        midpoint - start,
        end - midpoint,
    ))
}

fn canonical_branch(
    left: Option<Arc<RetirementNode>>,
    right: Option<Arc<RetirementNode>>,
    left_len: u64,
    right_len: u64,
) -> Option<Arc<RetirementNode>> {
    let retired =
        node_retired(left.as_deref(), left_len) + node_retired(right.as_deref(), right_len);
    if retired == 0 {
        None
    } else if retired == left_len + right_len {
        Some(Arc::new(RetirementNode::Full))
    } else {
        Some(Arc::new(RetirementNode::Branch {
            retired,
            resident_nodes: 1 + node_count(left.as_deref()) + node_count(right.as_deref()),
            left,
            right,
        }))
    }
}

fn node_retired(node: Option<&RetirementNode>, span_len: u64) -> u64 {
    match node {
        None => 0,
        Some(RetirementNode::Full) => span_len,
        Some(RetirementNode::Branch { retired, .. }) => *retired,
    }
}

fn retire_range_node(
    node: Option<Arc<RetirementNode>>,
    start: u64,
    end: u64,
    query_start: u64,
    query_end: u64,
) -> Option<Arc<RetirementNode>> {
    if query_end <= start || query_start >= end {
        return node;
    }
    if query_start <= start && end <= query_end {
        return Some(Arc::new(RetirementNode::Full));
    }
    if matches!(node.as_deref(), Some(RetirementNode::Full)) {
        return node;
    }
    let midpoint = start + (end - start) / 2;
    let (left, right) = match node.as_deref() {
        Some(RetirementNode::Branch { left, right, .. }) => (
            left.as_ref().map(Arc::clone),
            right.as_ref().map(Arc::clone),
        ),
        None => (None, None),
        Some(RetirementNode::Full) => unreachable!("full range handled above"),
    };
    let left = retire_range_node(left, start, midpoint, query_start, query_end);
    let right = retire_range_node(right, midpoint, end, query_start, query_end);
    canonical_branch(left, right, midpoint - start, end - midpoint)
}

fn count_retired_node(
    node: Option<&RetirementNode>,
    start: u64,
    end: u64,
    query_start: u64,
    query_end: u64,
) -> u64 {
    #[cfg(test)]
    record_structural_recurrence_footprint(|footprint| {
        footprint.interval_range_probes += 1;
        footprint.interval_candidates_examined += usize::from(node.is_some());
    });
    if node.is_none() || query_end <= start || query_start >= end {
        return 0;
    }
    if query_start <= start && end <= query_end {
        return node_retired(node, end - start);
    }
    match node {
        None => 0,
        Some(RetirementNode::Full) => end.min(query_end).saturating_sub(start.max(query_start)),
        Some(RetirementNode::Branch { left, right, .. }) => {
            let midpoint = start + (end - start) / 2;
            count_retired_node(left.as_deref(), start, midpoint, query_start, query_end)
                + count_retired_node(right.as_deref(), midpoint, end, query_start, query_end)
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
fn project_slice_node(
    node: Option<&RetirementNode>,
    start: u64,
    end: u64,
    slice_start: u64,
    slice_end: u64,
    target: &mut Option<Arc<RetirementNode>>,
    target_len: u64,
) {
    if node.is_none() || slice_end <= start || slice_start >= end {
        return;
    }
    match node {
        None => {}
        Some(RetirementNode::Full) => {
            let overlap_start = start.max(slice_start) - slice_start;
            let overlap_end = end.min(slice_end) - slice_start;
            *target = retire_range_node(target.take(), 0, target_len, overlap_start, overlap_end);
        }
        Some(RetirementNode::Branch { left, right, .. }) => {
            let midpoint = start + (end - start) / 2;
            project_slice_node(
                left.as_deref(),
                start,
                midpoint,
                slice_start,
                slice_end,
                target,
                target_len,
            );
            project_slice_node(
                right.as_deref(),
                midpoint,
                end,
                slice_start,
                slice_end,
                target,
                target_len,
            );
        }
    }
}

fn find_added_ordinal(
    after: Option<&RetirementNode>,
    start: u64,
    end: u64,
    before: &SparseRetirementSet,
) -> Option<u64> {
    #[cfg(test)]
    record_structural_recurrence_footprint(|footprint| {
        footprint.interval_range_probes += 1;
        footprint.interval_candidates_examined += usize::from(after.is_some());
    });
    match after {
        None => None,
        Some(RetirementNode::Full) => before
            .first_live_at_or_after(start)
            .filter(|ordinal| *ordinal < end),
        Some(RetirementNode::Branch { left, right, .. }) => {
            let midpoint = start + (end - start) / 2;
            find_added_ordinal(left.as_deref(), start, midpoint, before)
                .or_else(|| find_added_ordinal(right.as_deref(), midpoint, end, before))
        }
    }
}

fn is_retired_node(node: Option<&RetirementNode>, start: u64, end: u64, ordinal: u64) -> bool {
    #[cfg(test)]
    record_structural_recurrence_footprint(|footprint| {
        footprint.interval_range_probes += 1;
        footprint.interval_candidates_examined += usize::from(node.is_some());
    });
    match node {
        None => false,
        Some(RetirementNode::Full) => true,
        Some(RetirementNode::Branch { left, right, .. }) => {
            let midpoint = start + (end - start) / 2;
            if ordinal < midpoint {
                is_retired_node(left.as_deref(), start, midpoint, ordinal)
            } else {
                is_retired_node(right.as_deref(), midpoint, end, ordinal)
            }
        }
    }
}

fn first_live_node(
    node: Option<&RetirementNode>,
    start: u64,
    end: u64,
    ordinal: u64,
) -> Option<u64> {
    #[cfg(test)]
    record_structural_recurrence_footprint(|footprint| {
        footprint.interval_range_probes += 1;
        footprint.interval_candidates_examined += usize::from(node.is_some());
    });
    if ordinal >= end || matches!(node, Some(RetirementNode::Full)) {
        return None;
    }
    match node {
        None => Some(start.max(ordinal)),
        Some(RetirementNode::Full) => None,
        Some(RetirementNode::Branch { left, right, .. }) => {
            let midpoint = start + (end - start) / 2;
            if ordinal < midpoint {
                first_live_node(left.as_deref(), start, midpoint, ordinal)
                    .or_else(|| first_live_node(right.as_deref(), midpoint, end, midpoint))
            } else {
                first_live_node(right.as_deref(), midpoint, end, ordinal)
            }
        }
    }
}

#[cfg(test)]
fn last_live_node(
    node: Option<&RetirementNode>,
    start: u64,
    end: u64,
    ordinal: u64,
) -> Option<u64> {
    #[cfg(test)]
    record_structural_recurrence_footprint(|footprint| {
        footprint.interval_range_probes += 1;
        footprint.interval_candidates_examined += usize::from(node.is_some());
    });
    if ordinal < start || matches!(node, Some(RetirementNode::Full)) {
        return None;
    }
    match node {
        None => Some(ordinal.min(end - 1)),
        Some(RetirementNode::Full) => None,
        Some(RetirementNode::Branch { left, right, .. }) => {
            let midpoint = start + (end - start) / 2;
            if ordinal >= midpoint {
                last_live_node(right.as_deref(), midpoint, end, ordinal)
                    .or_else(|| last_live_node(left.as_deref(), start, midpoint, midpoint - 1))
            } else {
                last_live_node(left.as_deref(), start, midpoint, ordinal)
            }
        }
    }
}

fn encode_node_signature(
    node: Option<&RetirementNode>,
    sink: &mut dyn CanonicalSignatureSink,
) -> Result<(), EngineV2Error> {
    match node {
        None => sink.write_u8(0),
        Some(RetirementNode::Full) => sink.write_u8(1),
        Some(RetirementNode::Branch {
            retired,
            left,
            right,
            ..
        }) => {
            sink.write_u8(2)?;
            sink.write_u64(*retired)?;
            encode_node_signature(left.as_deref(), sink)?;
            encode_node_signature(right.as_deref(), sink)
        }
    }
}

fn node_count(node: Option<&RetirementNode>) -> usize {
    match node {
        None => 0,
        Some(RetirementNode::Full) => 1,
        Some(RetirementNode::Branch { resident_nodes, .. }) => *resident_nodes,
    }
}

fn retirement_validation(message: &str) -> EngineV2Error {
    EngineV2Error::ModelValidation(message.to_string())
}

fn retirement_invariant(message: &str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "structural-retirement",
        message: message.to_string(),
    }
}
