use crossbeam_channel::bounded;
use crossterm::event::{self, Event, KeyCode};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ma_core::{EndpointHealthRecord, EndpointStatus, RuntimeEvent, RuntimeHandle};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph};
use ratatui::Terminal;
use std::collections::HashMap;
use std::io::{stdout, Stdout};
use std::time::Duration;

#[derive(Clone, Default)]
struct UiSnapshot {
    overview: HashMap<EndpointStatus, usize>,
    endpoints: Vec<EndpointHealthRecord>,
}

impl UiSnapshot {
    fn overview_text(&self) -> Line {
        Line::from(vec![
            Span::styled(
                format!(
                    "G: {} ",
                    self.overview.get(&EndpointStatus::Up).cloned().unwrap_or(0)
                ),
                Style::default().fg(Color::Green),
            ),
            Span::styled(
                format!(
                    "Y: {} ",
                    self.overview
                        .get(&EndpointStatus::Degraded)
                        .cloned()
                        .unwrap_or(0)
                ),
                Style::default().fg(Color::Yellow),
            ),
            Span::styled(
                format!(
                    "R: {}",
                    self.overview
                        .get(&EndpointStatus::Down)
                        .cloned()
                        .unwrap_or(0)
                ),
                Style::default().fg(Color::Red),
            ),
        ])
    }
}

#[derive(Default)]
struct UiState {
    overview: HashMap<EndpointStatus, usize>,
    endpoints: HashMap<String, EndpointHealthRecord>,
}

impl UiState {
    fn apply(&mut self, event: RuntimeEvent) {
        match event {
            RuntimeEvent::EndpointUpdate(record) => {
                self.endpoints.insert(record.service_id.clone(), record);
                self.recount_overview();
            }
            RuntimeEvent::MetricArrived(_point) => {}
            RuntimeEvent::AnomalyTriggered(_event) => {}
            RuntimeEvent::SpecsApplied(_) | RuntimeEvent::ReloadRejected(_) => {}
        }
    }

    fn recount_overview(&mut self) {
        self.overview.clear();
        for record in self.endpoints.values() {
            *self.overview.entry(record.status.clone()).or_default() += 1;
        }
    }

    fn snapshot(&self) -> UiSnapshot {
        UiSnapshot {
            overview: self.overview.clone(),
            endpoints: self.endpoints.values().cloned().collect(),
        }
    }
}

pub async fn run_tui(handle: RuntimeHandle) -> anyhow::Result<()> {
    let (tx, rx) = bounded::<UiSnapshot>(64);
    let tx_events = tx.clone();
    tokio::spawn(async move {
        let mut state = UiState::default();
        let mut events = handle.subscribe_events();
        loop {
            match events.recv().await {
                Ok(ev) => {
                    state.apply(ev);
                    let _ = tx_events.try_send(state.snapshot());
                }
                Err(_) => break,
            }
        }
    });

    drop(tx);
    tokio::task::spawn_blocking(move || render_loop(rx)).await??;
    Ok(())
}

fn render_loop(rx: crossbeam_channel::Receiver<UiSnapshot>) -> anyhow::Result<()> {
    enable_raw_mode()?;
    let mut stdout = stdout();
    crossterm::execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    while let Ok(snapshot) = rx.recv() {
        draw_frame(&mut terminal, &snapshot)?;
        if event::poll(Duration::from_millis(10))? {
            if let Event::Key(key) = event::read()? {
                if matches!(key.code, KeyCode::Char('q') | KeyCode::Esc) {
                    break;
                }
            }
        }
    }

    cleanup_terminal(&mut terminal)?;
    Ok(())
}

fn draw_frame(
    terminal: &mut Terminal<CrosstermBackend<Stdout>>,
    snapshot: &UiSnapshot,
) -> anyhow::Result<()> {
    terminal.draw(|frame| {
        let layout = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(40), Constraint::Percentage(60)])
            .split(frame.size());

        let overview_block = Paragraph::new(snapshot.overview_text())
            .block(Block::default().title("Overview").borders(Borders::ALL));
        frame.render_widget(overview_block, layout[0]);

        let endpoint_lines: Vec<Line> = snapshot
            .endpoints
            .iter()
            .map(|record| {
                Line::from(vec![
                    Span::raw(format!("{} ", record.service_id)),
                    Span::styled(
                        format!("{:?} ", record.status),
                        match record.status {
                            EndpointStatus::Up => Style::default().fg(Color::Green),
                            EndpointStatus::Degraded => Style::default().fg(Color::Yellow),
                            EndpointStatus::Down => Style::default().fg(Color::Red),
                        },
                    ),
                    Span::raw(format!("{:.0} ms", record.latency_ms)),
                ])
            })
            .collect();
        let endpoints_block = Paragraph::new(endpoint_lines)
            .block(Block::default().title("Endpoints").borders(Borders::ALL));
        frame.render_widget(endpoints_block, layout[1]);
    })?;
    Ok(())
}

fn cleanup_terminal(terminal: &mut Terminal<CrosstermBackend<Stdout>>) -> anyhow::Result<()> {
    disable_raw_mode()?;
    crossterm::execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;
    Ok(())
}
