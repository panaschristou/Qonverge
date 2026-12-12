use super::{
    CompactFamilyCursor, CursorFrame, CursorState, EngineV2Error, InstanceId, InstanceRange,
    SpawnFrameState, StructuralFamilyKey, TemplateId,
};

impl CursorState {
    pub(crate) fn bind_structural_family(
        &mut self,
        spawn: TemplateId,
        key: StructuralFamilyKey,
        instances: InstanceRange,
    ) -> Result<(), EngineV2Error> {
        if self.try_bind_structural_family(spawn, &key, instances)? {
            return Ok(());
        }
        Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "compact family recipe has no matching pending cursor frame".to_string(),
        })
    }

    fn try_bind_structural_family(
        &mut self,
        spawn: TemplateId,
        key: &StructuralFamilyKey,
        instances: InstanceRange,
    ) -> Result<bool, EngineV2Error> {
        if let Some(CursorFrame::Spawn {
            template,
            state:
                SpawnFrameState::CompactFamily {
                    count, authority, ..
                },
        }) = self.frames.last_mut()
        {
            if *template == spawn && authority.is_none() {
                if *count != instances.len() {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: "compact family recipe disagrees with its pending cursor frame"
                            .to_string(),
                    });
                }
                *authority = Some(CompactFamilyCursor {
                    key: *key,
                    instances,
                });
                return Ok(true);
            }
        }
        if let Some(CursorFrame::Spawn {
            state: SpawnFrameState::CuttingFragments { children, .. },
            ..
        }) = self.frames.last_mut()
        {
            for child in children {
                if child.try_bind_structural_family(spawn, key, instances)? {
                    return Ok(true);
                }
            }
        }
        if let Some(CursorFrame::Window { children, .. }) = self.frames.last_mut() {
            for child in children {
                if child.try_bind_structural_family(spawn, key, instances)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(crate) fn structural_family_for_instance(
        &self,
        instance: InstanceId,
    ) -> Option<&StructuralFamilyKey> {
        self.structural_family_window_for_instance(instance)
            .map(|(family, _)| family)
    }

    pub(crate) fn structural_family_window_for_instance(
        &self,
        instance: InstanceId,
    ) -> Option<(&StructuralFamilyKey, u32)> {
        if let Some(CursorFrame::Spawn {
            state:
                SpawnFrameState::CompactFamily {
                    max_in_flight,
                    authority: Some(authority),
                    ..
                },
            ..
        }) = self.frames.last()
        {
            if instance >= authority.instances.first()
                && instance < authority.instances.end_exclusive()
            {
                return Some((&authority.key, *max_in_flight));
            }
        }
        if let Some(CursorFrame::Spawn {
            state: SpawnFrameState::CuttingFragments { children, .. },
            ..
        }) = self.frames.last()
        {
            for child in children {
                if let Some(found) = child.structural_family_window_for_instance(instance) {
                    return Some(found);
                }
            }
        }
        if let Some(CursorFrame::Window { children, .. }) = self.frames.last() {
            for child in children {
                if let Some(found) = child.structural_family_window_for_instance(instance) {
                    return Some(found);
                }
            }
        }
        None
    }

    pub(crate) fn complete_structural_member(
        &mut self,
        instance: InstanceId,
        family_retired: bool,
    ) -> Result<(), EngineV2Error> {
        let directly_owned = matches!(
            self.frames.last(),
            Some(CursorFrame::Spawn {
                state:
                    SpawnFrameState::CompactFamily {
                        authority: Some(authority),
                        ..
                    },
                ..
            }) if instance >= authority.instances.first()
                && instance < authority.instances.end_exclusive()
        );
        if directly_owned {
            if family_retired {
                self.frames.pop();
                self.advance_completed_path()?;
            }
            return Ok(());
        }

        if let Some(index) = self.compact_child_index(instance, false)? {
            let Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) = self.frames.last_mut()
            else {
                unreachable!("matching compact child requires a cutting spawn frame")
            };
            return children[index].complete_structural_member(instance, family_retired);
        }
        if let Some(index) = self.compact_child_index(instance, true)? {
            let Some(CursorFrame::Window { children, .. }) = self.frames.last_mut() else {
                unreachable!("matching compact child requires a window frame")
            };
            return children[index].complete_structural_member(instance, family_retired);
        }

        Err(EngineV2Error::ModelValidation(format!(
            "instance {} is not owned by the cursor's compact family",
            instance.0
        )))
    }

    fn compact_child_index(
        &self,
        instance: InstanceId,
        window: bool,
    ) -> Result<Option<usize>, EngineV2Error> {
        let children = match self.frames.last() {
            Some(CursorFrame::Window { children, .. }) if window => children,
            Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) if !window => children,
            _ => return Ok(None),
        };
        let mut matches = children
            .iter()
            .enumerate()
            .filter(|(_, child)| child.structural_family_for_instance(instance).is_some());
        let first = matches.next().map(|(index, _)| index);
        if matches.next().is_some() {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: format!(
                    "instance {} belongs to multiple compact child families",
                    instance.0
                ),
            });
        }
        Ok(first)
    }
}
