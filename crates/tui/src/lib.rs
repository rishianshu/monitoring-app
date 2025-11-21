use chrono::{Duration as ChronoDuration, Utc};
use crossbeam_channel::{bounded, RecvTimeoutError};
use crossterm::event::{self, Event, KeyCode};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ma_core::{
    DatasetFreshnessRecord, EndpointHealthRecord, EndpointStatus, RuntimeEvent, RuntimeHandle,
    YarnAppRecord,
};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph};
use ratatui::Terminal;
use std::collections::HashMap;
use std::io::{stdout, Stdout};
use std::time::Duration;

const DEFAULT_DIFF_WINDOW_SECS: i64 = 15 * 60;

#[derive(Clone, Default)]
struct UiSnapshot {
    overview: HashMap<EndpointStatus, usize>,
    endpoints: Vec<EndpointHealthRecord>,
    datasets: Vec<DatasetFreshnessRecord>,
    jobs: Vec<YarnAppRecord>,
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

    fn freshness_lines(&self, diff_mode: bool, diff_window: ChronoDuration) -> Vec<Line> {
        let mut datasets = self.datasets.clone();
        datasets.sort_by(|a, b| b.lag_s.cmp(&a.lag_s).then(a.dataset_id.cmp(&b.dataset_id)));
        if diff_mode {
            let cutoff = Utc::now() - diff_window;
            datasets.retain(|record| record.last_change_ts >= cutoff);
        }
        let mut lines = Vec::new();
        lines.push(Line::from(vec![
            Span::styled(
                format!("{:<18}", "dataset"),
                Style::default().fg(Color::Cyan),
            ),
            Span::styled(
                format!("{:<12}", "service"),
                Style::default().fg(Color::Cyan),
            ),
            Span::styled(
                format!("{:<10}", "max_ts"),
                Style::default().fg(Color::Cyan),
            ),
            Span::styled(format!("{:<8}", "lag_s"), Style::default().fg(Color::Cyan)),
            Span::styled(format!("{:<8}", "status"), Style::default().fg(Color::Cyan)),
            Span::styled("reason", Style::default().fg(Color::Cyan)),
        ]));
        if datasets.is_empty() {
            lines.push(Line::from("no dataset samples yet"));
            return lines;
        }
        for record in datasets {
            let ts_str = record.max_ts.format("%H:%M:%S").to_string();
            let status_style = match record.status.as_str() {
                "red" => Style::default().fg(Color::Red),
                "yellow" => Style::default().fg(Color::Yellow),
                "green" => Style::default().fg(Color::Green),
                _ => Style::default().fg(Color::Magenta),
            };
            lines.push(Line::from(vec![
                Span::raw(format!("{:<18}", record.dataset_id)),
                Span::raw(format!("{:<12}", record.service_id)),
                Span::raw(format!("{:<10}", ts_str)),
                Span::raw(format!("{:<8}", record.lag_s)),
                Span::styled(format!("{:<8}", record.status.to_uppercase()), status_style),
                Span::raw(record.reason.clone().unwrap_or_else(|| "".to_string())),
            ]));
        }
        lines
    }

    fn job_lines(&self, queue_filter: &Option<String>, app_filter: &Option<String>) -> Vec<Line> {
        let jobs = job_panel_rows(&self.jobs, queue_filter.as_deref(), app_filter.as_deref());
        let mut lines = Vec::new();
        lines.push(Line::from(vec![
            Span::styled("app_id        ", Style::default().fg(Color::Cyan)),
            Span::styled("queue   ", Style::default().fg(Color::Cyan)),
            Span::styled("type   ", Style::default().fg(Color::Cyan)),
            Span::styled("state   ", Style::default().fg(Color::Cyan)),
            Span::styled("final   ", Style::default().fg(Color::Cyan)),
            Span::styled("wait_s ", Style::default().fg(Color::Cyan)),
            Span::styled("dur_s ", Style::default().fg(Color::Cyan)),
            Span::styled("status ", Style::default().fg(Color::Cyan)),
            Span::styled("reason", Style::default().fg(Color::Cyan)),
        ]));
        if jobs.is_empty() {
            lines.push(Line::from("no jobs matching filter"));
            return lines;
        }
        for job in jobs {
            let status_style = match job.status.as_str() {
                "red" => Style::default().fg(Color::Red),
                "yellow" => Style::default().fg(Color::Yellow),
                "unknown" => Style::default().fg(Color::Magenta),
                _ => Style::default().fg(Color::Green),
            };
            lines.push(Line::from(vec![
                Span::raw(format!("{:<12} ", job.app_id)),
                Span::raw(format!("{:<7} ", job.queue)),
                Span::raw(format!("{:<6} ", job.app_type)),
                Span::raw(format!("{:<7} ", job.state)),
                Span::raw(format!("{:<7} ", job.final_status)),
                Span::raw(format!("{:<6} ", job.wait_s)),
                Span::raw(format!("{:<6} ", job.duration_s)),
                Span::styled(format!("{:<6} ", job.status.to_uppercase()), status_style),
                Span::raw(job.reason.unwrap_or_default()),
            ]));
        }
        lines
    }
}

#[derive(Default)]
struct UiState {
    overview: HashMap<EndpointStatus, usize>,
    endpoints: HashMap<String, EndpointHealthRecord>,
    datasets: HashMap<String, DatasetFreshnessRecord>,
    jobs: HashMap<String, YarnAppRecord>,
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
            RuntimeEvent::DatasetFreshness(record) => {
                self.datasets.insert(record.dataset_id.clone(), record);
            }
            RuntimeEvent::YarnApp(record) => {
                self.jobs.insert(record.app_id.clone(), record);
            }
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
            datasets: self.datasets.values().cloned().collect(),
            jobs: self.jobs.values().cloned().collect(),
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
    let mut snapshot = UiSnapshot::default();
    let diff_window = ChronoDuration::seconds(DEFAULT_DIFF_WINDOW_SECS);
    let mut diff_mode = false;
    let mut queue_filter: Option<String> = None;
    let mut app_filter: Option<String> = None;
    loop {
        match rx.recv_timeout(Duration::from_millis(200)) {
            Ok(new_snapshot) => snapshot = new_snapshot,
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
        draw_frame(
            &mut terminal,
            &snapshot,
            diff_mode,
            diff_window,
            &queue_filter,
            &app_filter,
        )?;
        if event::poll(Duration::from_millis(10))? {
            if let Event::Key(key) = event::read()? {
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => break,
                    KeyCode::Char('d') | KeyCode::Char('D') => {
                        diff_mode = !diff_mode;
                    }
                    KeyCode::Char('f') | KeyCode::Char('F') => {
                        let options = unique_sorted(snapshot.jobs.iter().map(|r| r.queue.clone()));
                        queue_filter = cycle_filter(queue_filter, &options);
                    }
                    KeyCode::Char('t') | KeyCode::Char('T') => {
                        let options =
                            unique_sorted(snapshot.jobs.iter().map(|r| r.app_type.clone()));
                        app_filter = cycle_filter(app_filter, &options);
                    }
                    _ => {}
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
    diff_mode: bool,
    diff_window: ChronoDuration,
    queue_filter: &Option<String>,
    app_filter: &Option<String>,
) -> anyhow::Result<()> {
    terminal.draw(|frame| {
        let layout = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(3),
                Constraint::Percentage(30),
                Constraint::Percentage(35),
                Constraint::Percentage(32),
            ])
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

        let freshness_lines = snapshot.freshness_lines(diff_mode, diff_window);
        let title = if diff_mode {
            format!(
                "Freshness Δ{}m",
                std::cmp::max(1_i64, diff_window.num_minutes())
            )
        } else {
            "Freshness (lag desc)".to_string()
        };
        let freshness_block = Paragraph::new(freshness_lines)
            .block(Block::default().title(title).borders(Borders::ALL));
        frame.render_widget(freshness_block, layout[2]);

        let jobs_lines = snapshot.job_lines(queue_filter, app_filter);
        let title = format!(
            "Jobs (queue={} appType={})",
            queue_filter.as_deref().unwrap_or("all"),
            app_filter.as_deref().unwrap_or("all")
        );
        let jobs_block =
            Paragraph::new(jobs_lines).block(Block::default().title(title).borders(Borders::ALL));
        frame.render_widget(jobs_block, layout[3]);
    })?;
    Ok(())
}

fn cleanup_terminal(terminal: &mut Terminal<CrosstermBackend<Stdout>>) -> anyhow::Result<()> {
    disable_raw_mode()?;
    crossterm::execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;
    Ok(())
}

/// Returns the filtered+sorted list of job records used by the Jobs panel.
pub fn job_panel_rows(
    jobs: &[YarnAppRecord],
    queue_filter: Option<&str>,
    app_filter: Option<&str>,
) -> Vec<YarnAppRecord> {
    let mut rows: Vec<_> = jobs
        .iter()
        .cloned()
        .filter(|job| queue_filter.map_or(true, |q| job.queue == q))
        .filter(|job| app_filter.map_or(true, |app| job.app_type == app))
        .collect();
    rows.sort_by(|a, b| {
        status_rank(&a.status)
            .cmp(&status_rank(&b.status))
            .then(b.wait_s.cmp(&a.wait_s))
            .then_with(|| a.app_id.cmp(&b.app_id))
    });
    rows
}

fn status_rank(status: &str) -> i32 {
    match status {
        s if s.eq_ignore_ascii_case("red") => 0,
        s if s.eq_ignore_ascii_case("yellow") => 1,
        s if s.eq_ignore_ascii_case("unknown") => 2,
        _ => 3,
    }
}

fn unique_sorted<I>(iter: I) -> Vec<String>
where
    I: Iterator<Item = String>,
{
    let mut values: Vec<String> = iter.collect();
    values.sort();
    values.dedup();
    values
}

fn cycle_filter(current: Option<String>, options: &[String]) -> Option<String> {
    if options.is_empty() {
        return None;
    }
    if let Some(value) = current {
        if let Some(idx) = options.iter().position(|opt| opt == &value) {
            if idx + 1 < options.len() {
                return Some(options[idx + 1].clone());
            } else {
                return None;
            }
        }
    }
    Some(options[0].clone())
}
