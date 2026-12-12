# Cloud-Based Parallel Data Processing Service

**Course:** Cloud and Distributed Systems — SICT 4313

**University:** Islamic University of Gaza (IUG)

## 1. Project Overview

A cloud-based data processing service using Apache Spark, FastAPI, and a web interface for dataset processing, statistical analysis, and machine learning.

## 2. Tested Local Environment

| Component | Version |
|---|---|
| Python | 3.15.0 |
| Java JDK | 21 LTS |
| Apache Spark | 4.3.0 |
| FastAPI | 0.166.0 |
| Uvicorn | 0.56.0 |
| NumPy | 2.5.5 |
| Pandas | 3.1.2 |
| PyArrow | 26.0.1 |

## 3. Installation

1. Clone the repository.

2. Install Python 3.15 and Java JDK 21.

3. Create a Python virtual environment named `.venv`.

4. Install dependencies from `backend/requirements-lock.txt`.

5. Configure the `JAVA_HOME` environment variable.

6. Ensure the project path does not contain spaces. On Windows, a virtual drive using `subst` can be used as a workaround.
```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r backend/requirements-lock.txt
.\.venv\Scripts\python.exe -m pip check
```

Configure JAVA_HOME using your actual JDK installation path:

```powershell
$env:JAVA_HOME = "C:\path\to\jdk-21"
```

If the project path contains spaces, use a virtual drive:

```powershell
subst S: "$PWD"
Set-Location S:\
```

Start the project:

```powershell
.\run_project.bat
```

## 4. Running the Project

Execute `run_project.bat` from the configured project directory.

The script configures the Spark environment, starts the backend server, and opens the frontend in the default browser.

- Backend: http://127.0.0.1:8000

- API Documentation: http://127.0.0.1:8000/docs

## 5. Restarting the Project

Stop the running backend server using Ctrl+C, then execute `restart_server.bat`.

## 6. Local Validation Results

- Python dependency validation: Passed.

- Spark SQL processing: Passed.

- Python worker execution: Passed.

- Pandas DataFrame conversion: Passed.

- PyArrow acceleration: Passed.

- Backend API registration: Passed.

- Statistical processing through API: Passed.

- Result storage and retrieval: Passed.

- Frontend statistical processing: Passed.

## 7. Known Limitations

- PySpark reports incomplete compatibility with Pandas 3.x.

- Windows Hadoop native library warnings remain, but did not prevent the tested operations.

- The Windows startup scripts require JAVA_HOME to be configured beforehand.

- Paths containing spaces may require a virtual drive workaround.

- Environment reproduction on other team members' computers has not yet been verified.

- Linux and Azure deployment have not yet been validated.

## 8. Development Status

The local runtime environment has been configured and tested on Windows.

Persistent job management, distributed Spark cluster configuration, Azure deployment, and performance benchmarking remain under development.

## 9. Academic Purpose

This project is developed for educational purposes as part of the Cloud and Distributed Systems course.
