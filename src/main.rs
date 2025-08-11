use std::sync::{Arc, Mutex as StdMutex};
use tokio::task;

#[derive(Debug, Clone)]
pub enum TaskStatus {
    Pending,
    Running,
    Completed,
    Failed(String),
}
#[derive(Debug)]
pub struct Task {
    pub id: u32,
    pub name: String,
    pub description: String,
    pub status: Arc<StdMutex<TaskStatus>>,
    pub cancel_token: Option<tokio::sync::oneshot::Sender<()>>,
}

pub struct TaskManager {
    pub tasks: Arc<StdMutex<Vec<Task>>>,
    pub next_id: u32,
}

impl TaskManager {
    pub fn new() -> Self {
        TaskManager {
            tasks: Arc::new(StdMutex::new(Vec::new())),
            next_id: 0,
        }
    }

    pub async fn submit<F, Fut, R>(&mut self, name: String, task_fn: F) -> u32
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = R> + Send + 'static,
        R: Send + 'static,
    {
        let id: u32 = self.next_id;
        self.next_id += 1;

        let status: Arc<StdMutex<TaskStatus>> = Arc::new(StdMutex::new(TaskStatus::Pending));
        let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();

        let task: Task = Task {
            id,
            name: name.clone(),
            description: String::new(),
            status: status.clone(),
            cancel_token: Some(cancel_tx),
        };

        let task_future = async move {
            // Update status to Running
            *status.lock().unwrap() = TaskStatus::Running;

            tokio::select! {
                _ = cancel_rx => {
                    *status.lock().unwrap() = TaskStatus::Failed(format!("Task {} was cancelled", id));
                }
                _result = task_fn() => {
                    *status.lock().unwrap() = TaskStatus::Completed;
                }
            }
        };
        let _handle: task::JoinHandle<()> = task::spawn(task_future);

        self.tasks.lock().unwrap().push(task);

        id
    }

    pub fn task_list(&self) -> Vec<(u32, String, TaskStatus)> {
        self.tasks
            .lock()
            .unwrap()
            .iter()
            .map(|task| {
                (
                    task.id,
                    task.name.clone(),
                    task.status.lock().unwrap().clone(),
                )
            })
            .collect()
    }

    pub fn cancel_task(&mut self, id: u32) -> bool {
        let mut tasks = self.tasks.lock().unwrap();
        if let Some(task) = tasks.iter_mut().find(|t| t.id == id) {
            if let Some(cancel_token) = task.cancel_token.take() {
                cancel_token.send(()).ok();
                *task.status.lock().unwrap() =
                    TaskStatus::Failed(format!("Task {} was cancelled", id));
                true
            } else {
                println!("Task {} cannot be cancelled as it has no cancel token", id);
                false
            }
        } else {
            false
        }
    }
}

#[tokio::main]
async fn main() {
    let mut task_manager = TaskManager::new();

    let task_id = task_manager
        .submit("Example Task".into(), || async {
            // Simulate some work
            tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
            "Task Result"
        })
        .await;

    println!("Submitted task with ID: {}", task_id);

    // Wait a bit to see the task running
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // List tasks
    let tasks = task_manager.task_list();
    println!("Current tasks: {:?}", tasks);

    // Cancel the task
    let cancelled = task_manager.cancel_task(task_id);
    println!("Cancelled task {}: {}", task_id, cancelled);

    // Wait a bit and check task status again
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    let tasks_after_cancel = task_manager.task_list();
    println!("Tasks after cancellation: {:?}", tasks_after_cancel);
}
