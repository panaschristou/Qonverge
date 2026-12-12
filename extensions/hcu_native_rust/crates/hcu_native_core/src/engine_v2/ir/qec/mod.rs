use self::helpers::{
    apply_in_flight, controller_operation, decode_operation, decoder_in_flight,
    reserve_template_ids,
};
use super::{
    ForkTemplate, JoinTemplate, NodeTemplate, Program, RetryTemplate, SequenceTemplate,
    TransferTemplate, WindowTemplate,
};

use std::collections::BTreeSet;

use crate::engine_v2::foundation::{
    limits::CanonicalSignatureSink, EngineV2Error, JobId, LaneId, LogicalOpId, TemplateId, TokenId,
};
use crate::engine_v2::qec::{
    QecBufferTokenEdit, QecPhase, QecProcessEdit, QecProcessTemplate, QecProfile,
    QecProgramAuthority, QecStore,
};
use crate::engine_v2::resource::{Allocation, ResourceClass, RoutePolicy};

mod helpers;

impl QecProgramAuthority for Program {
    fn qec_process_authority(&self, root: TemplateId) -> Option<&QecProcessTemplate> {
        self.qec_process(root)
    }

    fn qec_phase_authority(&self, template: TemplateId) -> Option<(TemplateId, QecPhase)> {
        self.qec_phase(template)
    }
}

impl QecStore {
    pub fn from_program(program: &Program) -> Result<Self, EngineV2Error> {
        program.validate()?;
        Ok(Self::default())
    }

    pub fn phase_ready(
        &self,
        program: &Program,
        identity: &LogicalOpId,
    ) -> Result<bool, EngineV2Error> {
        self.phase_ready_with_authority(program, identity)
    }

    pub fn plan_phase_admission(
        &self,
        program: &Program,
        identity: &LogicalOpId,
        decoder_lane: Option<LaneId>,
    ) -> Result<Option<QecProcessEdit>, EngineV2Error> {
        self.plan_phase_admission_with_authority(program, identity, decoder_lane)
    }

    pub fn plan_phase_completion(
        &self,
        program: &Program,
        identity: &LogicalOpId,
    ) -> Result<Option<QecProcessEdit>, EngineV2Error> {
        self.plan_phase_completion_with_authority(program, identity)
    }

    pub fn plan_phase_completion_with_seed(
        &self,
        program: &Program,
        identity: &LogicalOpId,
        seed_authority: u64,
    ) -> Result<Option<QecProcessEdit>, EngineV2Error> {
        self.plan_phase_completion_with_seed_authority(program, identity, seed_authority)
    }

    pub fn plan_buffer_token_handoff(
        &self,
        program: &Program,
        producer: &LogicalOpId,
        token: TokenId,
        allocation: Allocation,
    ) -> Result<QecBufferTokenEdit, EngineV2Error> {
        self.plan_buffer_token_handoff_with_authority(program, producer, token, allocation)
    }
}

impl QecProcessTemplate {
    pub fn lower_into(
        program: &mut Program,
        next_template: &mut u32,
        job: JobId,
        dqc_round: TemplateId,
        profile: QecProfile,
    ) -> Result<Self, EngineV2Error> {
        profile.validate()?;
        program.template(dqc_round)?;
        let (ids, next_after) = reserve_template_ids(*next_template, 15)?;
        if let Some(id) = ids.iter().find(|id| program.template(**id).is_ok()) {
            return Err(EngineV2Error::ModelValidation(format!(
                "duplicate template id {}",
                id.0
            )));
        }
        let readout = ids[0];
        let syndrome_transfer = ids[1];
        let decode = ids[2];
        let feedback_transfer = ids[3];
        let apply = ids[4];
        let commit = ids[5];
        let producer_round = ids[6];
        let producer_stream = ids[7];
        let decoder_window = ids[8];
        let decoder_stream = ids[9];
        let apply_round = ids[10];
        let apply_stream = ids[11];
        let join = ids[12];
        let segment = ids[13];
        let root = ids[14];
        let controller = profile.binding.controller;
        let decoder = profile.binding.decoder;
        let decoder_windows = profile.window.window_count(profile.rounds)?;
        let decoder_in_flight = decoder_in_flight(&profile, decoder_windows)?;
        let apply_in_flight = apply_in_flight(&profile)?;
        let templates = [
            (
                readout,
                controller_operation("QEC_READOUT", profile.timing.readout, controller),
            ),
            (
                syndrome_transfer,
                NodeTemplate::Transfer(TransferTemplate {
                    stage: "QEC_SYNDROME_TX".to_string(),
                    source: controller,
                    destination: decoder,
                    payload_bytes: profile.syndrome_bytes,
                    route_policy: RoutePolicy::ShortestPathLatency,
                    duration_override: Some(profile.timing.syndrome_transfer),
                    persistent_output_buffer: profile
                        .binding
                        .syndrome_buffer
                        .map(|buffer| buffer.resource),
                }),
            ),
            (
                decode,
                decode_operation(
                    "QEC_DECODE",
                    profile.timing.decode_first,
                    decoder,
                    profile.binding.decoder_class,
                ),
            ),
            (
                feedback_transfer,
                NodeTemplate::Transfer(TransferTemplate {
                    stage: "QEC_FEEDBACK_TX".to_string(),
                    source: decoder,
                    destination: controller,
                    payload_bytes: profile.feedback_bytes,
                    route_policy: RoutePolicy::ShortestPathLatency,
                    duration_override: Some(profile.timing.feedback_transfer),
                    persistent_output_buffer: profile
                        .binding
                        .feedback_buffer
                        .map(|buffer| buffer.resource),
                }),
            ),
            (
                apply,
                controller_operation("QEC_CTRL_APPLY", profile.timing.apply, controller),
            ),
            (
                commit,
                controller_operation("QEC_COMMIT", profile.timing.commit, controller),
            ),
            (
                producer_round,
                NodeTemplate::Sequence(SequenceTemplate::new(vec![
                    dqc_round,
                    readout,
                    syndrome_transfer,
                ])),
            ),
            (
                producer_stream,
                NodeTemplate::Window(WindowTemplate::new(producer_round, profile.rounds, 1)?),
            ),
            (
                decoder_window,
                NodeTemplate::Sequence(SequenceTemplate::new(vec![decode, feedback_transfer])),
            ),
            (
                decoder_stream,
                NodeTemplate::Window(WindowTemplate::new(
                    decoder_window,
                    decoder_windows,
                    decoder_in_flight,
                )?),
            ),
            (
                apply_round,
                NodeTemplate::Sequence(SequenceTemplate::new(vec![apply, commit])),
            ),
            (
                apply_stream,
                NodeTemplate::Window(WindowTemplate::new(
                    apply_round,
                    profile.rounds,
                    apply_in_flight,
                )?),
            ),
            (
                join,
                NodeTemplate::Join(JoinTemplate {
                    expected_children: 3,
                }),
            ),
            (
                segment,
                NodeTemplate::Fork(ForkTemplate {
                    children: vec![producer_stream, decoder_stream, apply_stream],
                    join,
                }),
            ),
            (
                root,
                NodeTemplate::Retry(RetryTemplate {
                    body: segment,
                    max_attempts: profile
                        .fault_policy
                        .retry_policy()
                        .map_or(1, |policy| policy.max_attempts()),
                }),
            ),
        ];
        let mut candidate = program.clone();
        for (id, template) in templates {
            candidate.insert(id, template)?;
        }
        let process = Self {
            job,
            rounds: profile.rounds,
            profile,
            dqc_round,
            readout,
            syndrome_transfer,
            decode,
            feedback_transfer,
            apply,
            commit,
            producer_round,
            producer_stream,
            decoder_window,
            decoder_stream,
            apply_round,
            apply_stream,
            join,
            segment,
            root,
        };
        process.validate(&candidate)?;
        candidate.register_qec_process(process.clone())?;
        *program = candidate;
        *next_template = next_after;
        Ok(process)
    }

    pub fn validate(&self, program: &Program) -> Result<(), EngineV2Error> {
        self.profile.validate()?;
        if self.rounds != self.profile.rounds || self.rounds == 0 {
            return Err(EngineV2Error::ModelValidation(
                "QEC process/profile round counts disagree".to_string(),
            ));
        }
        let all_templates = self.executable_templates();
        if all_templates.iter().copied().collect::<BTreeSet<_>>().len() != all_templates.len() {
            return Err(EngineV2Error::ModelValidation(
                "QEC process templates are not unique".to_string(),
            ));
        }
        for template in &all_templates {
            program.template(*template)?;
        }
        let expected_phases = [
            (
                self.readout,
                controller_operation(
                    "QEC_READOUT",
                    self.profile.timing.readout,
                    self.profile.binding.controller,
                ),
            ),
            (
                self.syndrome_transfer,
                NodeTemplate::Transfer(TransferTemplate {
                    stage: "QEC_SYNDROME_TX".to_string(),
                    source: self.profile.binding.controller,
                    destination: self.profile.binding.decoder,
                    payload_bytes: self.profile.syndrome_bytes,
                    route_policy: RoutePolicy::ShortestPathLatency,
                    duration_override: Some(self.profile.timing.syndrome_transfer),
                    persistent_output_buffer: self
                        .profile
                        .binding
                        .syndrome_buffer
                        .map(|buffer| buffer.resource),
                }),
            ),
            (
                self.decode,
                decode_operation(
                    "QEC_DECODE",
                    self.profile.timing.decode_first,
                    self.profile.binding.decoder,
                    self.profile.binding.decoder_class,
                ),
            ),
            (
                self.feedback_transfer,
                NodeTemplate::Transfer(TransferTemplate {
                    stage: "QEC_FEEDBACK_TX".to_string(),
                    source: self.profile.binding.decoder,
                    destination: self.profile.binding.controller,
                    payload_bytes: self.profile.feedback_bytes,
                    route_policy: RoutePolicy::ShortestPathLatency,
                    duration_override: Some(self.profile.timing.feedback_transfer),
                    persistent_output_buffer: self
                        .profile
                        .binding
                        .feedback_buffer
                        .map(|buffer| buffer.resource),
                }),
            ),
            (
                self.apply,
                controller_operation(
                    "QEC_CTRL_APPLY",
                    self.profile.timing.apply,
                    self.profile.binding.controller,
                ),
            ),
            (
                self.commit,
                controller_operation(
                    "QEC_COMMIT",
                    self.profile.timing.commit,
                    self.profile.binding.controller,
                ),
            ),
        ];
        for (template, expected) in expected_phases {
            if program.template(template)? != &expected {
                return Err(EngineV2Error::ModelValidation(format!(
                    "QEC phase contract for template {} disagrees with its profile",
                    template.0
                )));
            }
        }
        let decoder_windows = self.profile.window.window_count(self.rounds)?;
        let expected = [
            (
                self.producer_round,
                NodeTemplate::Sequence(SequenceTemplate::new(vec![
                    self.dqc_round,
                    self.readout,
                    self.syndrome_transfer,
                ])),
            ),
            (
                self.producer_stream,
                NodeTemplate::Window(WindowTemplate::new(self.producer_round, self.rounds, 1)?),
            ),
            (
                self.decoder_window,
                NodeTemplate::Sequence(SequenceTemplate::new(vec![
                    self.decode,
                    self.feedback_transfer,
                ])),
            ),
            (
                self.decoder_stream,
                NodeTemplate::Window(WindowTemplate::new(
                    self.decoder_window,
                    decoder_windows,
                    decoder_in_flight(&self.profile, decoder_windows)?,
                )?),
            ),
            (
                self.apply_round,
                NodeTemplate::Sequence(SequenceTemplate::new(vec![self.apply, self.commit])),
            ),
            (
                self.apply_stream,
                NodeTemplate::Window(WindowTemplate::new(
                    self.apply_round,
                    self.rounds,
                    apply_in_flight(&self.profile)?,
                )?),
            ),
            (
                self.join,
                NodeTemplate::Join(JoinTemplate {
                    expected_children: 3,
                }),
            ),
            (
                self.segment,
                NodeTemplate::Fork(ForkTemplate {
                    children: vec![self.producer_stream, self.decoder_stream, self.apply_stream],
                    join: self.join,
                }),
            ),
            (
                self.root,
                NodeTemplate::Retry(RetryTemplate {
                    body: self.segment,
                    max_attempts: self
                        .profile
                        .fault_policy
                        .retry_policy()
                        .map_or(1, |policy| policy.max_attempts()),
                }),
            ),
        ];
        for (template, expected) in expected {
            if program.template(template)? != &expected {
                return Err(EngineV2Error::ModelValidation(
                    "QEC concurrent stream topology is noncanonical".to_string(),
                ));
            }
        }
        Ok(())
    }
}

impl QecProcessTemplate {
    pub const fn phase_template(&self, phase: QecPhase) -> TemplateId {
        match phase {
            QecPhase::Readout => self.readout,
            QecPhase::SyndromeTransfer => self.syndrome_transfer,
            QecPhase::Decode => self.decode,
            QecPhase::FeedbackTransfer => self.feedback_transfer,
            QecPhase::Apply => self.apply,
            QecPhase::Commit => self.commit,
        }
    }

    pub const fn phase_for_template(&self, template: TemplateId) -> Option<QecPhase> {
        if template.0 == self.readout.0 {
            Some(QecPhase::Readout)
        } else if template.0 == self.syndrome_transfer.0 {
            Some(QecPhase::SyndromeTransfer)
        } else if template.0 == self.decode.0 {
            Some(QecPhase::Decode)
        } else if template.0 == self.feedback_transfer.0 {
            Some(QecPhase::FeedbackTransfer)
        } else if template.0 == self.apply.0 {
            Some(QecPhase::Apply)
        } else if template.0 == self.commit.0 {
            Some(QecPhase::Commit)
        } else {
            None
        }
    }

    pub(crate) const fn phase_bindings(&self) -> [(TemplateId, QecPhase); 6] {
        [
            (self.readout, QecPhase::Readout),
            (self.syndrome_transfer, QecPhase::SyndromeTransfer),
            (self.decode, QecPhase::Decode),
            (self.feedback_transfer, QecPhase::FeedbackTransfer),
            (self.apply, QecPhase::Apply),
            (self.commit, QecPhase::Commit),
        ]
    }

    pub(crate) fn executable_templates(&self) -> Vec<TemplateId> {
        vec![
            self.dqc_round,
            self.readout,
            self.syndrome_transfer,
            self.decode,
            self.feedback_transfer,
            self.apply,
            self.commit,
            self.producer_round,
            self.producer_stream,
            self.decoder_window,
            self.decoder_stream,
            self.apply_round,
            self.apply_stream,
            self.join,
            self.segment,
            self.root,
        ]
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"QPT6")?;
        sink.write_i64(self.job.0)?;
        sink.write_u64(self.profile.source_ordinal)?;
        sink.write_u64(self.rounds)?;
        for template in [
            self.dqc_round,
            self.readout,
            self.syndrome_transfer,
            self.decode,
            self.feedback_transfer,
            self.apply,
            self.commit,
            self.producer_round,
            self.producer_stream,
            self.decoder_window,
            self.decoder_stream,
            self.apply_round,
            self.apply_stream,
            self.join,
            self.segment,
            self.root,
        ] {
            sink.write_u32(template.0)?;
        }
        sink.write_u32(self.profile.binding.controller.0)?;
        sink.write_len_prefixed(
            self.profile.binding.controller_name.as_bytes(),
            "QEC controller name",
        )?;
        sink.write_u32(self.profile.binding.decoder.0)?;
        sink.write_len_prefixed(
            self.profile.binding.decoder_name.as_bytes(),
            "QEC decoder name",
        )?;
        sink.write_u8(match self.profile.binding.decoder_class {
            ResourceClass::Cpu => 0,
            ResourceClass::Gpu => 1,
            ResourceClass::Qa => 2,
            ResourceClass::Dqc => 3,
            ResourceClass::QaCtrl => 4,
            ResourceClass::DqcCtrl => 5,
            ResourceClass::Other => 6,
        })?;
        for buffer in [
            self.profile.binding.syndrome_buffer,
            self.profile.binding.feedback_buffer,
        ] {
            match buffer {
                Some(buffer) => {
                    sink.write_u8(1)?;
                    sink.write_u32(buffer.resource.0)?;
                    sink.write_u64(buffer.capacity_tokens)?;
                }
                None => sink.write_u8(0)?,
            }
        }
        for duration in [
            self.profile.timing.readout,
            self.profile.timing.syndrome_transfer,
            self.profile.timing.decode_first,
            self.profile.timing.decode_steady,
            self.profile.timing.feedback_transfer,
            self.profile.timing.apply,
            self.profile.timing.commit,
        ] {
            sink.write_i128(duration.raw())?;
        }
        self.profile.window.encode_signature(sink)?;
        sink.write_u32(self.profile.parallel_windows)?;
        sink.write_u64(self.profile.syndrome_bytes)?;
        sink.write_u64(self.profile.feedback_bytes)?;
        self.profile.fault_policy.encode_signature(sink)?;
        sink.write_len_prefixed(self.profile.code.family.as_bytes(), "QEC code family")?;
        sink.write_u64(self.profile.code.distance)?;
        sink.write_u64(self.profile.code.data_qubits)?;
        sink.write_u64(self.profile.code.checks)
    }
}
