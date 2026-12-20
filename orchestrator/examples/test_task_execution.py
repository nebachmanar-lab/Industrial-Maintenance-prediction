
import time

from core.task_execution import TaskExecution


# Create a task execution record
execution = TaskExecution(
    run_id="run_001",
    task_id="fetch_sensor_data"
)

print("Task:", execution.task_id)
print("Initial status:", execution.status)

# Start execution
execution.start()

print("Status after starting:", execution.status)

# Simulate execution and a retry
time.sleep(1)
execution.record_retry()

print("Retry count:", execution.retry_count)

# Simulate completion
time.sleep(1)
execution.finish("SUCCESS")

print("Final status:", execution.status)
print("Start time:", execution.start_time)
print("End time:", execution.end_time)
print("Duration:", execution.duration, "seconds")
print("Error:", execution.error)

