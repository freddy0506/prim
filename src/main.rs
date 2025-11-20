use clap::Parser;
use std::thread;
use std::sync::{ mpsc, Arc };

use crate::my_threads::DataQueue;

mod my_threads;
mod ui;

#[derive(Parser)]
struct Args {
    /// Files to be checked 
    paths: Vec<std::path::PathBuf>,
    /// Slows down the check algorithm by the given miliseconds
    #[arg(short, long)]
    slow: Option<u16>,
}



fn main() {
    let args = Args::parse();

    // create a producer thread
    thread::scope(|s| {

        // the queue to manage all the data
        let data_queue = Arc::new(DataQueue::new());
        let (tx_ui, rx_ui) = mpsc::channel();
        let (tx_controller, rx_controller) = mpsc::channel();

        // create the producer thread
        let producer_data = Arc::clone(&data_queue);
        let producer_tx_ui = tx_ui.clone();
        s.spawn(move || {
            my_threads::producer(
                producer_data,
                args.paths,
                producer_tx_ui
            )
        });


        // create the controller for the consumers
        let consumer_data = Arc::clone(&data_queue);
        let controller_tx_ui = tx_ui.clone();
        s.spawn(move || {
            my_threads::controller(
                consumer_data,
                rx_controller, 
                controller_tx_ui);
        });

        // create the UI to manave and show the results
        s.spawn(move || {
            ui::my_ui(
                tx_controller,
                tx_ui,
                rx_ui
            )
        });
    })
}
