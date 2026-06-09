/*
 * Copyright (C) 2026 The Android Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Orchestration configuration representation.

use crate::condition::Condition;
use crate::configuration_parser::parse_configurations_and_log_errors;
use crate::configuration_parser::parse_configurations_or_fail;
use crate::orchestration_state::OrchestrationState;
use sdv_orchestration_common::fqin::Fqin;
use sdv_orchestration_common::instance_state::InstanceState;
use sdv_orchestration_common::mode::Mode;
use sdv_orchestration_common::retry_configuration::RetryConfiguration;
use sdv_status_rs::SdvResult;
use std::collections::HashMap;
use std::collections::HashSet;

pub(crate) struct Configuration {
    /// List of conditions and corresponding instances states.
    ///
    /// All conditions satisfied by the current orchestration state are contributing to the evaluation of the service instances states.
    state_conditions: Vec<(Condition, HashMap<Fqin, InstanceState>)>,

    /// Map that contains for each service bundle, which custom modes they are allowed to publish.
    /// We use FQIN as key but we don't care about the instance name.
    custom_modes: HashMap<Fqin, HashSet<String>>,

    /// Map that contains for each service bundle, its retry configuration (if one exists).
    retry_mapping: HashMap<Fqin, RetryConfiguration>,

    condition_eval_cache: Vec<bool>,
    mode_to_conditions: HashMap<Mode, Vec<usize>>,
    cached_instances_states: HashMap<Fqin, InstanceState>,
}

impl Configuration {
    pub fn new(vm_config_path: Option<String>, service_bundle_config_paths: &[&str]) -> Self {
        let (state_conditions, custom_modes, retry_mapping) =
            parse_configurations_and_log_errors(vm_config_path, service_bundle_config_paths);
        let (condition_eval_cache, mode_to_conditions, cached_instances_states) =
            init_cache(&state_conditions);
        Self {
            state_conditions,
            custom_modes,
            retry_mapping,
            condition_eval_cache,
            mode_to_conditions,
            cached_instances_states,
        }
    }

    pub fn get_custom_modes(&self) -> HashMap<Fqin, HashSet<String>> {
        self.custom_modes.clone()
    }

    pub fn get_retry_mapping(&self) -> HashMap<Fqin, RetryConfiguration> {
        self.retry_mapping.clone()
    }

    #[allow(dead_code)] // TODO not used at runtime
    pub fn new_or_fail_on_bad_vm_config(
        vm_config_path: Option<String>,
        service_bundle_config_paths: &[&str],
    ) -> SdvResult<Self> {
        let (state_conditions, custom_modes, retry_mapping) =
            parse_configurations_or_fail(vm_config_path, service_bundle_config_paths)?;
        let (condition_eval_cache, mode_to_conditions, cached_instances_states) =
            init_cache(&state_conditions);
        Ok(Self {
            state_conditions,
            custom_modes,
            retry_mapping,
            condition_eval_cache,
            mode_to_conditions,
            cached_instances_states,
        })
    }

    pub fn update_cache(&mut self, mode: &Mode, orchestration_state: &OrchestrationState) -> bool {
        if let Some(dependent_indices) = self.mode_to_conditions.get(mode) {
            let mut cache_changed = false;
            for &index in dependent_indices {
                let (condition, _) = &self.state_conditions[index];
                let new_val = condition.evaluate(orchestration_state);
                if self.condition_eval_cache[index] != new_val {
                    self.condition_eval_cache[index] = new_val;
                    cache_changed = true;
                }
            }

            if cache_changed {
                self.cached_instances_states = self.get_instances_states_from_cache();
            }
            cache_changed
        } else {
            false
        }
    }

    pub fn get_cached_instances_states(&self) -> &HashMap<Fqin, InstanceState> {
        &self.cached_instances_states
    }

    pub fn recompute_cache_and_states(&mut self, orchestration_state: &OrchestrationState) {
        self.condition_eval_cache.clear();
        for (condition, _) in &self.state_conditions {
            self.condition_eval_cache.push(condition.evaluate(orchestration_state));
        }
        self.cached_instances_states = self.get_instances_states_from_cache();
    }

    fn get_instances_states_from_cache(&self) -> HashMap<Fqin, InstanceState> {
        let mut acc: HashMap<&Fqin, InstanceState> = HashMap::new();
        for (i, is_satisfied) in self.condition_eval_cache.iter().enumerate() {
            if *is_satisfied {
                let (_, instances_states) = &self.state_conditions[i];
                for (fqin, state) in instances_states {
                    acc.entry(fqin)
                        .and_modify(|previous_state| {
                            *previous_state = previous_state.merge_with(state)
                        })
                        .or_insert(state.clone());
                }
            }
        }
        acc.into_iter().map(|(fqin, state)| (fqin.clone(), state)).collect()
    }
}

fn init_cache(
    state_conditions: &[(Condition, HashMap<Fqin, InstanceState>)],
) -> (Vec<bool>, HashMap<Mode, Vec<usize>>, HashMap<Fqin, InstanceState>) {
    let orchestration_state = OrchestrationState::new();
    let mut mode_to_conditions: HashMap<Mode, Vec<usize>> = HashMap::new();
    let mut condition_eval_cache = Vec::with_capacity(state_conditions.len());

    for (i, (condition, _)) in state_conditions.iter().enumerate() {
        for mode in condition.get_dependent_modes() {
            mode_to_conditions.entry(mode.clone()).or_default().push(i);
        }
        condition_eval_cache.push(condition.evaluate(&orchestration_state));
    }

    for indices in mode_to_conditions.values_mut() {
        indices.sort_unstable();
        indices.dedup();
    }

    let mut acc: HashMap<&Fqin, InstanceState> = HashMap::new();
    for (i, is_satisfied) in condition_eval_cache.iter().enumerate() {
        if *is_satisfied {
            let (_, instances_states) = &state_conditions[i];
            for (fqin, state) in instances_states {
                acc.entry(fqin)
                    .and_modify(|previous_state| *previous_state = previous_state.merge_with(state))
                    .or_insert(state.clone());
            }
        }
    }
    let cached_instances_states =
        acc.into_iter().map(|(fqin, state)| (fqin.clone(), state)).collect();

    (condition_eval_cache, mode_to_conditions, cached_instances_states)
}
