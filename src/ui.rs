use std::{sync::mpsc, time::Duration};
use ratatui::{layout::{Constraint, Layout}, style::{Style, Stylize}, text::Text, widgets::{Block, BorderType, Borders, Row, Table, Gauge}, Frame};
use crossterm::event::{self, Event};

pub enum UiMessage {
    NewFileStart(u8, String),
    ChunkFinish(u8, u32),
    ChunkMax(u8, u32),
    ChunkMin(u8, u32),
    NewThread(u8),
    EndThread(u8),
    KillThread(u8),
    SetNumberofChunks(u32),
    KillApplication
}

pub struct UiThread {
    id: u8,
    cur_file: String,
    max: u32,
    min: u32,
    status: String
}

pub struct UiData {
    threads: Vec<UiThread>,
    max: u32,
    min: u32,
    max_finished_chunk: u32,
    number_of_chunks: u32,
}
impl UiData {
    fn get_thread(&mut self, id: u8) -> &mut UiThread {
        for t in &mut self.threads {
            if t.id ==  id { return t }
        }
        panic!("Found message from dead thread");
    }
}

fn draw(ui_data: &UiData, frame: &mut Frame) {
    let thread_table = Table::default()
        .rows(ui_data.threads.iter().map(|x| 
            Row::new([
                x.id.to_string(), 
                x.cur_file.to_string(), 
                x.max.to_string(), 
                x.min.to_string(),
                x.status.clone()
            ]).style(
                match x.status.as_str() {
                    "Active" => Style::new().green(),
                    "Stopped" => Style::new().red(),
                    "Killed" => Style::new().gray(),
                    _ => Style::new()
                }
            )
        ))
        .widths([
            Constraint::Length(5),
            Constraint::Ratio(1, 4),
            Constraint::Ratio(1, 4),
            Constraint::Ratio(1, 4),
            Constraint::Length(10),
        ])
        .header(Row::new([
            "Id",
            "Current File",
            "Maximum",
            "Minimum",
            "Status",
        ]).style(Style::new().bold()).bottom_margin(1))
        .column_spacing(1)
        .footer(Row::new([
            "All".to_string(),
            ui_data.max_finished_chunk.to_string(),
            ui_data.max.to_string(),
            ui_data.min.to_string(),
            if ui_data.max_finished_chunk < ui_data.number_of_chunks -1 { "Running" } else { "Finished"}.to_string()
        ]).style(
        if ui_data.max_finished_chunk < ui_data.number_of_chunks -1 { Style::new().white() } else { Style::new().green()}
        ));

    let content= thread_table;

    let [top_table, gauge_line, bottom_help] = Layout::vertical([Constraint::Ratio(1, 1), Constraint::Length(1), Constraint::Length(1)]).areas(frame.area());

    frame.render_widget(Gauge::default()
        .percent((100.0 * ui_data.max_finished_chunk as f32/ui_data.number_of_chunks as f32).round() as u16), 
        gauge_line);

    frame.render_widget(
        content.block(
            Block::default()
            .title_top(" Prim calculator ")
            .borders(Borders::ALL)
            .border_type(BorderType::Plain)),
        top_table);

    frame.render_widget(
        Text::raw("A: Add new Thread  -  D: Kill Thread  -  Q: Quit Program"), bottom_help
        );
}

fn key_event_watcher(tx_ui: mpsc::Sender<UiMessage>, tx_controller: mpsc::Sender<i8>) {
    loop {
        if let Event::Key(e) = event::read().expect("failed to read event") {
            match e.code {
                event::KeyCode::Char('A') | event::KeyCode::Char('a') 
                    => { let _ = tx_controller.send(1); },
                event::KeyCode::Char('D') | event::KeyCode::Char('d') 
                    => { let _ = tx_controller.send(-1); },
                event::KeyCode::Char('Q') | event::KeyCode::Char('q') 
                    => {
                        tx_ui.send(UiMessage::KillApplication).expect("Ui died");
                        break
                    },
                _ => {}
            }
        }
    }
}

pub fn my_ui(
    tx_controller: mpsc::Sender<i8>,
    tx_ui: mpsc::Sender<UiMessage>,
    rx_ui: mpsc::Receiver<UiMessage>,
    ) {

    // for rendering
    let mut terminal = ratatui::init();

    // data to display
    let mut ui_data = UiData {
        threads: Vec::new(),
        max: 0,
        min: u32::MAX,
        max_finished_chunk: 0,
        number_of_chunks: u32::MAX,
    };

    // Create thread to handle keyinput async
    std::thread::spawn(move || { key_event_watcher(tx_ui, tx_controller) });

    loop {
        terminal.draw(|f| draw(&ui_data, f)).expect("Could not draw TUI");



        // commented for testing
        // recieve a new information
        let message = match rx_ui.recv() {
            Ok(p) => p,
            Err(_) => {
                panic!("No sender left, to talk to the ui :(");
            }
        };


        // update the ui
        use UiMessage::*;
        match message {
            ChunkMax(thread_id, max) => {
                // update global max
                if max > ui_data.max { ui_data.max = max }

                // update thread max
                let thread= ui_data.get_thread(thread_id);
                if max > thread.max { thread.max = max }

            },
            ChunkMin(thread_id, min) => {
                // update global min
                if min < ui_data.min { ui_data.min = min }

                // update thread min
                let thread= ui_data.get_thread(thread_id);
                if min < thread.min { thread.min = min }

            },
            ChunkFinish(_, chunk_id) => {
                if chunk_id > ui_data.max_finished_chunk { ui_data.max_finished_chunk = chunk_id }
            },
            NewFileStart(thread_id, file_name) => {
                ui_data.get_thread(thread_id).cur_file = file_name;
            },
            NewThread(thread_id) => {
                ui_data.threads.push(
                    UiThread { 
                        id: thread_id, 
                        cur_file: "---".to_string(),
                        max: 0, 
                        min: u32::MAX, 
                        status: "Active".to_string() 
                });
            },
            EndThread(thread_id) => {
                ui_data.get_thread(thread_id).status = "Stopped".to_string();
            },
            KillThread(thread_id) => {
                let end_thread = ui_data.get_thread(thread_id);
                end_thread.status = "Killed".to_string();
                end_thread.id = 0;

            },
            SetNumberofChunks(n_chunks) => {
                ui_data.number_of_chunks = n_chunks;
            }
            KillApplication => {
                break
            }
        }
    }

    ratatui::restore();
}
