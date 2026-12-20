# Dataset Documentation

## 1. AI4I 2020

**Original Dataset Name:** AI4I 2020 Predictive Maintenance Dataset

**Project Dataset Name:** Industrial Operating Conditions & Failure Records

**Source:** [UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/601/ai4i+2020+predictive+maintenance+dataset)

**Description:**

Industrial Operating Conditions & Failure Records dataset contains 10,000 synthetic observations representing industrial machine operating conditions. It includes variables such as product type, air temperature, process temperature, rotational speed, torque, tool wear, and machine failure indicators. It also provides different failure categories, making it useful for studying the relationship between operating conditions and equipment failures.

**Objective:**
- Analyze machine operating conditions and their relationship with failures.
- Use historical measurements to explore predictive maintenance and failure detection.

---

## 2. Equipment Anomaly

**Original Dataset Name:** Industrial Equipment Anomaly Detection

**Project Dataset Name:** equipment_anomaly_data

**Source:** [Kaggle – Industrial Equipment Anomaly Detection](https://www.kaggle.com/code/devraai/industrial-equipment-anomaly-detection)

**Description:**

This dataset contains industrial equipment measurements and condition-related information. Its variables include temperature, pressure, vibration, humidity, equipment type, location, and a fault indicator (`faulty`). It provides examples of equipment operating conditions that can be examined to identify abnormal behavior and distinguish faulty equipment from normal operation.

**Objective:**
- Examine equipment measurements to identify abnormal operating conditions.
- Analyze the relationship between sensor readings and equipment fault indicators.

---

## 3. Timestamped Sensor Measurements

**Original Dataset Name:** SKAB – `anomaly-free.csv`

**Project Dataset Name:** Timestamped Sensor Measurements

**Source:** [GitHub – SKAB](https://github.com/waico/SKAB/blob/master/data/anomaly-free/anomaly-free.csv)

**Description:**

This dataset contains timestamped measurements collected from sensors in a water circulation system. It includes variables such as accelerometer readings, current, pressure, temperature, thermocouple measurements, voltage, and volume flow rate. The timestamp allows the measurements to be studied in chronological order and used to understand how sensor values evolve over time.

**Objective:**
- Study the evolution of sensor measurements over time.
- Establish a baseline of normal operating behavior for time-series analysis and anomaly detection.

---

## 4. Sensor Tags

**Original Dataset Name:** Industrial Maintenance Synthetic Dataset – Sensor Tags

**Project Dataset Name:** Equipment & Sensor Metadata

**Source:** [Hugging Face – Industrial Maintenance Synthetic Dataset](https://huggingface.co/datasets/Jvachier/industrial-maintenance-synthetic)

**Description:**

The dataset contains descriptive information about industrial sensors and their associated equipment. It includes fields such as `Tag_name`, `Server_name`, `Description`, `Units`, `Building`, `Production_line`, `Equipment_ID`, `Equipment_type`, and `Variable_type`. Rather than containing actual sensor measurements, it provides metadata describing what each sensor represents and where it belongs.

**Objective:**
- Identify and describe sensors and the equipment associated with them.
- Provide metadata that can help organize and interpret industrial sensor measurements.

---

## 5. Maintenance Work Orders

**Original Dataset Name:** Industrial Maintenance Synthetic Dataset – Work Orders

**Project Dataset Name:** Industrial Maintenance History

**Source:** [Hugging Face – Industrial Maintenance Synthetic Dataset](https://huggingface.co/datasets/Jvachier/industrial-maintenance-synthetic)

**Description:**

Industrial Maintenance History dataset contains records of maintenance activities performed or planned for industrial equipment. It includes information such as `Equipment_ID`, `WorkOrder`, `OrderType`, `WorkOrderDescription`, maintenance activity details, scheduled and actual dates, work duration, and order status. These records provide information about maintenance operations and their progression over time.

**Objective:**
- Track maintenance activities and their associated equipment.
- Examine maintenance history, planned work, and completed operations.