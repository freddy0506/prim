use std::thread;
use std::sync::{ mpsc, Mutex, Arc };
use std::collections::VecDeque;
use std::time::Duration;

use crate::ui::UiMessage;

/// An error the Queue might return
enum DataQueueError {
    NoItemsLeft,
    WaitForProducer
}

struct Chunk {
    id: u32,
    file_name: String,
    data: Vec<u32>
}

/// DataQueue to be shared between consumers
pub struct DataQueue {
    queue: Mutex<VecDeque<Chunk>>,
    end: Mutex<bool>
}
impl DataQueue {
    pub fn new() -> Self {
        return Self {
            queue: Mutex::new(VecDeque::new()),
            end: Mutex::new(false)
        }
    }

    fn dequeue(&self) -> Result<Chunk, DataQueueError> {
        let mut locked_queue = self.queue.lock().unwrap();
        match locked_queue.pop_front() {
            Some(r) => Ok(r),
            None => {
                if *self.end.lock().unwrap() {
                    Err(DataQueueError::NoItemsLeft)
                } else {
                    Err(DataQueueError::WaitForProducer)
                }
            }
        }
    }

    fn enqueue(&self, new_chunk: Vec<u32>, file_name: String) {
        let mut locked_queue = self.queue.lock().unwrap();
        let next_id = locked_queue.len() as u32;
        locked_queue.push_back(Chunk {
            id: next_id,
            file_name,
            data: new_chunk
        });
    }

    fn len(&self) -> u32 {
        self.queue.lock().unwrap().len() as u32
    }

    fn is_end(&self) -> bool {
        self.queue.lock().unwrap().is_empty() && *self.end.lock().unwrap()
    }
}


/// A struct that holds connections to all current consumer threads
struct ConsumerStack {
   consumers: Vec<mpsc::Sender<bool>>,
}
impl ConsumerStack {
    pub fn new() -> Self {
        Self { consumers: vec![] }
    }


    /// Increases the amount of consumers by one
    pub fn add(&mut self,
        data: Arc<DataQueue>,
        tx_results: mpsc::Sender<UiMessage>
        ) {
        let (tx_kill, rx_kill) = mpsc::channel::<bool>();

        let next_id: u8 = self.consumers.len().clone().try_into().unwrap();
        thread::spawn(move || {
            consumer(
                next_id + 1,
                data,
                tx_results,
                rx_kill,
            )
        });

        self.consumers.push(tx_kill);
    }

    /// Decreases the amount of consumers by one
    pub fn remove(&mut self) {
        match self.consumers.pop() {
            Some(s) => s.send(true).expect("Already dead?"),
            None => println!("There are no consumers left")
        }
    }
}

/// This is a function that defines a consumer thread.
/// Many of these may be created
fn consumer(
    id: u8,
    data: Arc<DataQueue>,
    tx_ui: mpsc::Sender<UiMessage>,
    rx_kill: mpsc::Receiver<bool>
    ) {
    let current_file = "".to_string();
    let mut cur_max: u32 = 0;
    let mut cur_min: u32 = u32::MAX;

    // notify ui of my existence
    tx_ui.send(UiMessage::NewThread(id)).expect("ui broke");

    /// helper function to check if a number is prime
    fn is_prime(number: u32) -> bool {
        // check if it is the first
        if number == 1 { return false; }
        if number == 2 { return true; }

        // check all the others
        for i in 2..((number as f64).sqrt() as u32 + 1) {
            if number % i == 0 { return false; }
        }

        // wait a little bit to make the whole thing a bit slower
        thread::sleep(Duration::from_millis(5));

        // if no where found it is a prime. Hurray!
        return true;
    }



    loop {

        // get new data
        let cur_data = match data.dequeue() {
            Ok(d) => {
                tx_ui.send(UiMessage::NewFileStart(id, d.file_name.clone())).expect("ui broke");
                d
            },
            Err(DataQueueError::WaitForProducer) => {
                thread::sleep(Duration::from_millis(10));
                continue;
            },
            Err(DataQueueError::NoItemsLeft) => {
                tx_ui.send(UiMessage::EndThread(id)).expect("ui broke");
                return
            }
        };

        // calculate the results for this data and send them away
        cur_data.data.into_iter()
            .filter(|i| is_prime(i.to_owned()))
            .for_each(|i| {
                if i > cur_max { 
                    cur_max = i;
                    tx_ui.send(UiMessage::ChunkMax(id, cur_max)).expect("ui broke");
                }
                if i < cur_min { 
                    cur_min = i;
                    tx_ui.send(UiMessage::ChunkMin(id, cur_min)).expect("ui broke");
                }
            });

        tx_ui.send(UiMessage::ChunkFinish(id, cur_data.id)).expect("ui broke");


        // check if I should still exist
        if rx_kill.try_recv().is_ok() {
            tx_ui.send(UiMessage::KillThread(id)).expect("ui broke");
            return;
        }
    }
}


/// The controller manages the consumer threads.
/// It creates and destroys threads based on the controller signal
pub fn controller(
    data: Arc<DataQueue>,
    rx_controller: mpsc::Receiver<i8>,
    tx_ui: mpsc::Sender<UiMessage>,
    ) {

    // create a new management stack
    let mut cons_stack = ConsumerStack::new();

    loop {
        // if there is no data left kill this thread
        if data.is_end() { return }

        // if we have new commands execute them
        if let Ok(change) = rx_controller.try_recv() {
            //println!("recv controller");

            // add if positive
            for _ in 0..change {
                cons_stack.add(
                    Arc::clone(&data), 
                    tx_ui.clone());
            }

            // remove if negative
            for _ in change..0 {
                cons_stack.remove()
            }
        }

        // sleep a little bit, to not block the data Mutex
        thread::sleep(Duration::from_millis(50))
    }
}

pub fn producer( data: Arc<DataQueue>, paths: Vec<std::path::PathBuf>, ui_tx: mpsc::Sender<UiMessage>) {
    use std::fs;
    use std::path::PathBuf;
    use walkdir::WalkDir;


    // recursively go through all the give paths and return a list of files
    let files: Vec<PathBuf> = paths.iter()
        .map(|p| WalkDir::new(p).into_iter()
            .filter_map(|f| f.ok()))
        .flatten()
        .map(|p| p.into_path())
        .filter(|p| !p.is_dir())
        .collect();
            

    for file_path in files {

        // read the file
        let file = match fs::read_to_string(&file_path) {
            Ok(f) => f,
            Err(e) => {
                println!("Could not open {} {}", file_path.to_str().unwrap(), e);
                continue
            }
        };

        // split it to words and convert to numbers
        let numbers: Vec<u32> = file
            .split("\n").into_iter()
            .filter(|n| !n.is_empty())
            .filter_map(|n| match n.parse() {
                Ok(n) => Some(n),
                Err(_) => {
                    println!("Parsing Error ({})!", n);
                    None
                }
            }).collect();

        // split the numbers in chunks and send them
        for ch in numbers.chunks(40) {
            let filename = file_path.file_name().unwrap().to_str().unwrap().to_string();
            data.enqueue(ch.into(), filename);
        }
    }

    ui_tx.send(UiMessage::SetNumberofChunks(data.len())).expect("ui died");

    // let everybody know that all data was read
    *data.end.lock().unwrap() = true;
}
