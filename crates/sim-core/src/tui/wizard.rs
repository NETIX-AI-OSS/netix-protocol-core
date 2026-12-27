use crossterm::event::KeyCode;
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph};
use ratatui::Frame;

use crate::app::AppContext;
use crate::config::minimal::{MinimalConfigOptions, PresetSize};
use crate::config::SimulatorConfig;
use crate::tui::{Modal, TuiState};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WizardField {
    #[default]
    BuildingName,
    Location,
    Size,
    Plant,
    Ahus,
    Vavs,
    Meters,
    Save,
}

#[derive(Debug, Default)]
pub struct WizardState {
    /// The options being edited; an erased location stays `Some("")` until save.
    pub options: MinimalConfigOptions,
    pub selected: WizardField,
    pub editing_text: bool,
}

pub fn draw(f: &mut Frame, area: ratatui::layout::Rect, wizard: &WizardState) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(8), Constraint::Length(3)])
        .margin(1)
        .split(area);

    let options = &wizard.options;
    let size_label = match options.size {
        PresetSize::Small => "Small",
        PresetSize::Medium => "Medium",
    };

    let fields = [
        (
            WizardField::BuildingName,
            format!("Building name: {}", options.building_name),
        ),
        (
            WizardField::Location,
            format!(
                "Location (optional): {}",
                options
                    .location
                    .as_deref()
                    .filter(|location| !location.is_empty())
                    .unwrap_or("N/A")
            ),
        ),
        (
            WizardField::Size,
            format!("Preset size: {size_label} (Space toggles)"),
        ),
        (
            WizardField::Plant,
            format!(
                "Central plant: {}",
                if options.include_plant { "yes" } else { "no" }
            ),
        ),
        (
            WizardField::Ahus,
            format!("AHUs: {}", if options.include_ahus { "yes" } else { "no" }),
        ),
        (
            WizardField::Vavs,
            format!("VAVs: {}", if options.include_vavs { "yes" } else { "no" }),
        ),
        (
            WizardField::Meters,
            format!(
                "Meters: {}",
                if options.include_meters { "yes" } else { "no" }
            ),
        ),
        (WizardField::Save, "Save config".to_string()),
    ];

    let lines: Vec<Line> = fields
        .iter()
        .map(|(field, text)| {
            let marker = if wizard.selected == *field {
                "> "
            } else {
                "  "
            };
            let style = if wizard.selected == *field {
                Style::default()
                    .add_modifier(Modifier::BOLD)
                    .fg(Color::Cyan)
            } else {
                Style::default()
            };
            Line::from(Span::styled(format!("{marker}{text}"), style))
        })
        .collect();

    f.render_widget(
        Paragraph::new(lines).block(
            Block::default()
                .title(" Minimal config wizard ")
                .borders(Borders::ALL),
        ),
        chunks[0],
    );

    let help = if wizard.editing_text {
        "Type text | Enter done | Esc cancel"
    } else {
        "↑↓ move | Enter edit/toggle | Space toggle | Esc cancel"
    };
    f.render_widget(
        Paragraph::new(help).style(Style::default().fg(Color::DarkGray)),
        chunks[1],
    );
}

pub fn handle_key(
    state: &mut TuiState,
    code: KeyCode,
    ctx: &AppContext,
) -> Result<(), Box<dyn std::error::Error>> {
    let wizard = &mut state.wizard;

    if wizard.editing_text {
        match code {
            KeyCode::Esc => wizard.editing_text = false,
            KeyCode::Enter => wizard.editing_text = false,
            KeyCode::Backspace => match wizard.selected {
                WizardField::BuildingName => {
                    wizard.options.building_name.pop();
                }
                WizardField::Location => {
                    if let Some(location) = &mut wizard.options.location {
                        location.pop();
                    }
                }
                _ => {}
            },
            KeyCode::Char(c) => match wizard.selected {
                WizardField::BuildingName => wizard.options.building_name.push(c),
                WizardField::Location => wizard.options.location.get_or_insert_default().push(c),
                _ => {}
            },
            _ => {}
        }
        return Ok(());
    }

    match code {
        KeyCode::Esc => state.modal = Modal::None,
        KeyCode::Up => wizard.selected = prev_field(wizard.selected),
        KeyCode::Down => wizard.selected = next_field(wizard.selected),
        KeyCode::Char(' ') => toggle_field(wizard),
        KeyCode::Enter => match wizard.selected {
            WizardField::BuildingName | WizardField::Location => wizard.editing_text = true,
            WizardField::Save => {
                let mut opts = wizard.options.clone();
                opts.location = opts.location.filter(|location| !location.is_empty());
                let cfg = SimulatorConfig::from_minimal(&opts)?;
                SimulatorConfig::write_config(&ctx.meta.config_path, &cfg)?;
                ctx.log
                    .push(format!("Wrote minimal config for {}", opts.building_name));
                state.modal = Modal::PostSave;
            }
            _ => toggle_field(wizard),
        },
        _ => {}
    }
    Ok(())
}

fn toggle_field(wizard: &mut WizardState) {
    let options = &mut wizard.options;
    match wizard.selected {
        WizardField::Size => {
            options.size = match options.size {
                PresetSize::Small => PresetSize::Medium,
                PresetSize::Medium => PresetSize::Small,
            };
        }
        WizardField::Plant => options.include_plant = !options.include_plant,
        WizardField::Ahus => options.include_ahus = !options.include_ahus,
        WizardField::Vavs => options.include_vavs = !options.include_vavs,
        WizardField::Meters => options.include_meters = !options.include_meters,
        _ => {}
    }
}

fn next_field(field: WizardField) -> WizardField {
    match field {
        WizardField::BuildingName => WizardField::Location,
        WizardField::Location => WizardField::Size,
        WizardField::Size => WizardField::Plant,
        WizardField::Plant => WizardField::Ahus,
        WizardField::Ahus => WizardField::Vavs,
        WizardField::Vavs => WizardField::Meters,
        WizardField::Meters => WizardField::Save,
        WizardField::Save => WizardField::BuildingName,
    }
}

fn prev_field(field: WizardField) -> WizardField {
    match field {
        WizardField::BuildingName => WizardField::Save,
        WizardField::Location => WizardField::BuildingName,
        WizardField::Size => WizardField::Location,
        WizardField::Plant => WizardField::Size,
        WizardField::Ahus => WizardField::Plant,
        WizardField::Vavs => WizardField::Ahus,
        WizardField::Meters => WizardField::Vavs,
        WizardField::Save => WizardField::Meters,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Instant;

    use tokio::sync::Mutex;

    use super::*;
    use crate::app::snapshot::build_snapshot;
    use crate::app::{AppLog, AppMeta, AppMetrics};
    use crate::Simulation;

    /// Presses `keys` in a fresh wizard, saves, and returns the written config.
    async fn save_after(tag: &str, keys: &[KeyCode]) -> SimulatorConfig {
        let dir = std::env::temp_dir().join(format!("wizard-{tag}-{}", std::process::id()));
        let simulation = Simulation::new(&SimulatorConfig::load_default_embedded().unwrap());
        let ctx = AppContext {
            meta: AppMeta {
                building_name: "T".into(),
                config_path: dir.join("config.yaml"),
                protocol_label: String::new(),
                started_at: Instant::now(),
            },
            simulation: Arc::new(Mutex::new(simulation.unwrap())),
            metrics: Arc::new(AppMetrics::new()),
            log: Arc::new(AppLog::new()),
        };
        let snapshot = build_snapshot(&ctx.meta, &ctx.simulation, &ctx.metrics, vec![]).await;
        let mut state = TuiState::new(snapshot);
        for key in keys {
            handle_key(&mut state, *key, &ctx).unwrap();
        }
        state.wizard.selected = WizardField::Save;
        handle_key(&mut state, KeyCode::Enter, &ctx).unwrap();
        assert!(state.modal == Modal::PostSave);
        let cfg = SimulatorConfig::load_from_file(ctx.meta.config_path.to_str().unwrap()).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        cfg
    }

    #[tokio::test]
    async fn untouched_wizard_saves_the_minimal_defaults_without_a_location() {
        let cfg = save_after("defaults", &[]).await;
        assert_eq!(cfg.building.name, "Custom Building");
        assert_eq!(cfg.building.location, None);
    }

    #[tokio::test]
    async fn typed_location_is_saved_and_an_erased_one_is_omitted() {
        use KeyCode::{Backspace, Char, Down, Enter};
        let typed = save_after("typed", &[Down, Enter, Char('H'), Char('Q'), Enter]).await;
        assert_eq!(typed.building.location.as_deref(), Some("HQ"));
        let erased = save_after("erased", &[Down, Enter, Char('H'), Backspace, Enter]).await;
        assert_eq!(erased.building.location, None);
    }
}
