//! Fixtures shared by the adapter crates' tests; not part of the public API.

use std::collections::HashMap;

use crate::config::{
    AssetInstanceSpec, AssetTemplate, BuildingConfig, IdPolicy, SeasonalityConfig, SimulatorConfig,
    TemplatePointSpec, WeeklySchedule,
};

/// A config that expands to one device, `DEV-001` with id 1100, holding `points`.
pub fn single_device_config(points: Vec<TemplatePointSpec>) -> SimulatorConfig {
    SimulatorConfig {
        building: BuildingConfig {
            name: "T".into(),
            location: None,
            timezone: None,
        },
        seasonality: SeasonalityConfig {
            weekly_schedule: WeeklySchedule {
                weekday_occupancy: vec![],
                weekend_occupancy: vec![],
            },
        },
        id_policy: IdPolicy {
            device_id_base: 1000,
            per_template_block: 100,
        },
        templates: HashMap::from([(
            "tpl".to_string(),
            AssetTemplate {
                description: String::new(),
                points,
            },
        )]),
        instances: vec![AssetInstanceSpec {
            template: "tpl".into(),
            name_prefix: "DEV".into(),
            zone: None,
            count: 1,
        }],
        protocols: vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_device_config_expands_to_the_documented_device() {
        let devices = single_device_config(vec![]).expand().unwrap();
        assert_eq!(devices.len(), 1);
        assert_eq!(devices[0].device_id, 1100);
        assert_eq!(devices[0].name, "DEV-001");
    }
}
