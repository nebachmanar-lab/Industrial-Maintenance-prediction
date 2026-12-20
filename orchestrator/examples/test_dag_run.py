
import time

from core.dag_run import DAGRun


# Create a DAG run
dag_run = DAGRun("predictive_maintenance")

print("Run ID:", dag_run.run_id)
print("Initial status:", dag_run.status)

# Start execution
dag_run.start()

print("Status after starting:", dag_run.status)

# Simulate execution
time.sleep(2)

# Finish execution
dag_run.finish("SUCCESS")

print("Final status:", dag_run.status)
print("Start time:", dag_run.start_time)
print("End time:", dag_run.end_time)
print("Duration:", dag_run.duration, "seconds")
