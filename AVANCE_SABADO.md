# Entregable Académico: Avance de Arquitectura de Software (`AVANCE_SABADO.md`)

- **Título del Entregable:** Análisis Arquitectónico, Estado de Configuración y Propuesta de Mejora Continua
- **Nombre del Proyecto:** Medical IoT: Arquitectura Lambda Pura — Detección de Arritmias en Tiempo Real con Machine Learning (`lambda-architecture`)
- **Fecha de Generación:** 18 de noviembre de 2026

---

## 1. Evidencia de Conexión y Lectura del Repositorio

### 1.1. Estructura Principal del Repositorio
Se realizó la inspección de solo lectura del árbol de directorios del proyecto local en `Z:\Arquitectura de software\lambda-architecture` (excluyendo directorios de entorno y metadatos pesados como `venv/`, `.git/`, `__pycache__/`, `data/postgres/` y `batch/mlruns/`):

```text
lambda-architecture/
├── batch/
│   ├── batch_daily_processor.py   # Procesamiento por lotes (Batch Layer) desde Data Lake hacia PostgreSQL
│   ├── mlflow.db                  # Base de datos SQLite local para el backend store de MLflow
│   ├── scheduler.py               # Orquestador temporal que ejecuta batch_daily_processor.py cada 60s
│   └── train_model.py             # Entrenamiento del modelo Isolation Forest con MIT-BIH y registro en MLflow
├── data/
│   ├── datalake/
│   │   └── 2026-11-05/
│   │       └── raw_ecg.jsonl      # Master Dataset inmutable particionado por fecha (formato JSON Lines)
│   └── raw/
│       ├── 100.atr                # Anotaciones clínicas del registro 100 (MIT-BIH Arrhythmia Database)
│       ├── 100.dat                # Señal binaria de ECG del registro 100 (650,000 muestras)
│       ├── 100.hea                # Archivo de cabecera con metadatos de muestreo (WFDB)
│       └── 100.xws                # Configuración de visualización WFDB
├── data_sources/
│   └── sensor_simulador.py        # Productor Kafka que simula un monitor Holter a 100 Hz
├── docs/
│   ├── 01_fundamentos_arquitectura_lambda.md
│   ├── 02_fuente_datos_y_kafka.md
│   ├── 03_speed_layer_ia.md
│   ├── 04_batch_layer_y_datalake.md
│   ├── 05_serving_layer_fastapi.md
│   ├── 06_visualizacion_grafana.md
│   ├── 07_guia_operacion_y_solucion_fallos.md
│   ├── README.md
│   ├── Documentacion_Despliegue_Lambda_Architecture.docx
│   └── screenshots/               # Capturas de evidencia de ejecución del despliegue
├── serving/
│   └── query_api.py               # Serving Layer REST API en FastAPI (vistas Speed, Batch y Merge Lambda)
├── streaming/
│   ├── anomaly_detector.py        # Speed Layer: consumidor Kafka + inferencia MLflow con ventana deslizante
│   └── raw_to_datalake.py         # Consumidor Kafka (offset='earliest') para escritura Append-Only en Data Lake
├── .env                           # Variables de entorno locales (PostgreSQL, Kafka, MLflow)
├── .env.example                   # Plantilla base de variables de entorno
├── .gitignore                     # Reglas de exclusión de Git
├── clean_project.py               # Script utilitario de limpieza/reset del entorno de datos a cero
├── docker-compose.yml             # Definición de infraestructura (Zookeeper, Kafka, Postgres, Grafana, MLflow)
├── Documentacion_Despliegue_Lambda_Architecture.docx
├── main_launcher.py               # Interfaz gráfica (Tkinter) Command Center para iniciar/monitorear procesos
├── README.md                      # Documentación principal y guía de despliegue del proyecto
└── requirements.txt               # Dependencias de Python 3.12
```

### 1.2. Stack Tecnológico Detectado (Verificado en Archivos de Configuración)
A partir de la lectura directa de `requirements.txt`, `docker-compose.yml`, `.env.example` y `README.md`, el stack tecnológico real del sistema se compone de:

| Capa / Categoría | Tecnología / Librería | Versión / Imagen Verificada | Archivo Fuente de Verificación |
| :--- | :--- | :--- | :--- |
| **Lenguaje Base** | Python | `3.12` (Requisito estricto por extensiones C) | `README.md`, `venv` (`Python 3.12.10`) |
| **Streaming & Mensajería** | Apache Kafka + Zookeeper | `confluentinc/cp-kafka:7.4.0`, `cp-zookeeper:7.4.0` | `docker-compose.yml` |
| **Cliente Kafka en Python** | `kafka-python-ng` | `==2.2.2` | `requirements.txt` |
| **Lectura Biomédica (ECG)** | `wfdb` | `==4.1.2` (en `requirements.txt`) | `requirements.txt`, `batch/train_model.py` |
| **Machine Learning & Datos** | `scikit-learn`, `pandas`, `numpy` | `scikit-learn>=1.3.0`, `pandas>=2.0.0`, `numpy>=1.24.0` | `requirements.txt` |
| **Model Registry & Tracking** | MLflow | `ghcr.io/mlflow/mlflow:latest` / `mlflow>=2.10.0` | `docker-compose.yml`, `requirements.txt` |
| **Base de Datos Relacional** | PostgreSQL + `psycopg2-binary` | `postgres:15` / `psycopg2-binary>=2.9.9` | `docker-compose.yml`, `requirements.txt` |
| **Data Lake (Master Dataset)** | Archivos locales JSON Lines (`.jsonl`) | Particionado diario `data/datalake/YYYY-MM-DD/raw_ecg.jsonl` | `streaming/raw_to_datalake.py` |
| **Serving Layer (API REST)** | FastAPI + Uvicorn | `fastapi>=0.110.0`, `uvicorn>=0.28.0` | `requirements.txt`, `serving/query_api.py` |
| **Visualización / Dashboards** | Grafana | `grafana/grafana:10.0.0` | `docker-compose.yml` |
| **Orquestación & GUI Local** | Docker Compose / Tkinter (`tkinter`) | `docker-compose.yml` (`v3.8`) / Biblioteca estándar Python | `docker-compose.yml`, `main_launcher.py` |
| **Configuración de Entorno** | `python-dotenv` | `>=1.0.1` | `requirements.txt`, `.env.example` |

---

## 2. Estado del Repositorio (Git)

Se ejecutaron los comandos de diagnóstico de solo lectura sobre el repositorio Git local, obteniendo la siguiente salida exacta:

### 2.1. Rama Actual (`git branch --show-current`)
```text
master
```

### 2.2. Último Commit Registrado (`git log -1 --format="%H | %ad | %an | %s"`)
```text
a2ca3352d23c54177fd803e36bf2fa8d7bb72abf | Tue Sep 8 16:56:58 2026 -0600 | José Emmanuel Sandoval Sánchez | Correcion en Readme
```

### 2.3. Archivos Modificados o Sin Seguimiento (`git status --short`)
*(Nota: Estado capturado de forma previa a la creación de este archivo `AVANCE_SABADO.md`; todos los cambios previos se conservan intactos).*
```text
 M batch/train_model.py
?? Documentacion_Despliegue_Lambda_Architecture.docx
?? docs/Documentacion_Despliegue_Lambda_Architecture.docx
?? docs/screenshots/
```

### 2.4. Resumen de Cambios Previos sin Commitear (`git diff --stat`)
```text
 batch/train_model.py | 3 ++-
 1 file changed, 2 insertions(+), 1 deletion(-)
```
> **Detalle del cambio previo conservado en `batch/train_model.py`:** Se agregó el argumento `skops_trusted_types=["sklearn.tree._tree.Tree"]` dentro de `mlflow.sklearn.log_model(...)` (líneas 61-62) para compatibilidad de serialización segura con versiones recientes de MLflow/Scikit-Learn.

---

## 3. Vistas de la Arquitectura Actual

### 3.1. Vista Estática (Componentes y Relaciones)

La arquitectura estática del proyecto organiza los módulos de software siguiendo el patrón de **Arquitectura Lambda Pura**, separando responsabilidades en cinco paquetes principales (`data_sources`, `streaming`, `batch`, `serving` y la interfaz de control `main_launcher.py`), los cuales comparten configuración a través de `.env` y se apoyan en servicios externos definidos en `docker-compose.yml`.

```mermaid
flowchart TD
    subgraph Control["Control y Utilidades (Raíz)"]
        LAUNCHER["main_launcher.py\n(GUI Command Center)"]
        CLEANER["clean_project.py\n(Reset de Entorno)"]
        ENV[".env / python-dotenv\n(Configuración Global)"]
    end

    subgraph DataSources["Paquete: data_sources/"]
        RAW_FILES[("data/raw/100.dat & 100.hea\n(Dataset Clínico MIT-BIH)")]
        SENSOR["sensor_simulador.py\n(Productor de Telemetría ECG)"]
    end

    subgraph Streaming["Paquete: streaming/ (Speed Layer & Ingesta)"]
        DATALAKE_INGEST["raw_to_datalake.py\n(Consumidor Inmutable earliest)"]
        DETECTOR["anomaly_detector.py\n(Detector con Ventana Deslizante)"]
    end

    subgraph Batch["Paquete: batch/ (Batch Layer & IA)"]
        TRAIN["train_model.py\n(Entrenamiento Isolation Forest)"]
        SCHEDULER["scheduler.py\n(Orquestador Temporal 60s)"]
        BATCH_PROC["batch_daily_processor.py\n(Agregación Histórica Diaria)"]
        JSONL_LAKE[("data/datalake/YYYY-MM-DD/\nraw_ecg.jsonl")]
    end

    subgraph Serving["Paquete: serving/ (Serving Layer)"]
        QUERY_API["query_api.py\n(FastAPI REST Server)"]
    end

    subgraph ExternalInfra["Infraestructura Externa (docker-compose.yml)"]
        KAFKA[["Apache Kafka\n(Tópico: ecg_raw)"]]
        MLFLOW[["MLflow Tracking & Registry\n(Modelo: model_ecg)"]]
        POSTGRES[("PostgreSQL: medical_iot\n(cardiac_anomalies / vitals_daily_batch)")]
        GRAFANA[["Grafana Dashboard\n(Visualización Clínica)"]]
    end

    LAUNCHER -.->|"Inicia/Monitorea subprocesos"| SENSOR
    LAUNCHER -.->|"Inicia/Monitorea subprocesos"| DATALAKE_INGEST
    LAUNCHER -.->|"Inicia/Monitorea subprocesos"| DETECTOR
    LAUNCHER -.->|"Inicia/Monitorea subprocesos"| SCHEDULER
    LAUNCHER -.->|"Inicia/Monitorea subprocesos"| TRAIN
    LAUNCHER -.->|"Inicia/Monitorea subprocesos"| QUERY_API

    RAW_FILES -->|"Lectura WFDB"| SENSOR
    RAW_FILES -->|"Lectura WFDB"| TRAIN
    TRAIN -->|"Registra IsolationForest"| MLFLOW

    SENSOR -->|"Publica JSON (100 Hz)"| KAFKA
    KAFKA -->|"Consume (offset=earliest)"| DATALAKE_INGEST
    KAFKA -->|"Consume (offset=latest)"| DETECTOR

    DATALAKE_INGEST -->|"Append-Only"| JSONL_LAKE
    SCHEDULER -->|"Invoca subproceso"| BATCH_PROC
    JSONL_LAKE -->|"Lectura por lotes (Pandas)"| BATCH_PROC
    BATCH_PROC -->|"UPSERT vitals_daily_batch"| POSTGRES

    MLFLOW -->|"Carga models:/model_ecg/v"| DETECTOR
    DETECTOR -->|"INSERT cardiac_anomalies"| POSTGRES

    POSTGRES -->|"Consultas SQL (psycopg2)"| QUERY_API
    POSTGRES -->|"Consultas SQL Time Series / Table"| GRAFANA
```

#### Tabla de Responsabilidades de Componentes Principales

| Componente / Módulo | Ruta en el Repositorio | Responsabilidad Arquitectónica |
| :--- | :--- | :--- |
| **Simulador de Sensor ECG** | `data_sources/sensor_simulador.py` | Lee la primera derivación del registro clínico `data/raw/100` con `wfdb` y publica eventos JSON (`patient_id`, `ecg_value`, `timestamp`) cada 10 ms (100 Hz) en el tópico `ecg_raw` de Kafka. |
| **Entrenador de Modelo IA** | `batch/train_model.py` | Segmenta las 650,000 muestras de `data/raw/100` en 6,500 ventanas de 100 muestras, entrena un modelo `IsolationForest(contamination=0.01)` y lo registra en MLflow como `model_ecg`. |
| **Ingestor al Data Lake** | `streaming/raw_to_datalake.py` | Consume del tópico `ecg_raw` con política `auto_offset_reset='earliest'` y grupo `datalake-group`, persistiendo cada mensaje de forma inmutable (*append-only*) en `data/datalake/YYYY-MM-DD/raw_ecg.jsonl`. |
| **Detector de Anomalías (Speed Layer)** | `streaming/anomaly_detector.py` | Consume en tiempo real de `ecg_raw` (`auto_offset_reset='latest'`), descarga la última versión de `model_ecg` desde MLflow, mantiene una ventana deslizante (`deque(maxlen=100)`) por paciente e inserta el resultado en la tabla `cardiac_anomalies`. |
| **Procesador Diario (Batch Layer)** | `batch/batch_daily_processor.py` | Lee todas las muestras del día desde `raw_ecg.jsonl` con Pandas, calcula agregaciones exactas (`count`, `mean`, `max`, `min`) por `patient_id` y hace `INSERT ... ON CONFLICT DO UPDATE` en la tabla `vitals_daily_batch`. |
| **Orquestador Batch** | `batch/scheduler.py` | Ejecuta `batch_daily_processor.py` periódicamente cada 60 segundos mediante `subprocess.run` para actualizar la vista histórica en PostgreSQL. |
| **Query API (Serving Layer)** | `serving/query_api.py` | Servicio FastAPI que expone `/realtime` (Speed Layer), `/batch` (Batch Layer), `/summary` y `/unified/{patient_id}` (fusión o *Lambda Merge* de ambas capas). |
| **Command Center GUI** | `main_launcher.py` | Aplicación de escritorio en Tkinter que verifica el estado de los puertos TCP (`9092`, `5432`, `5001`, `8000`) y permite iniciar/detener los scripts Python visualizando sus consolas en vivo. |
| **Limpiador de Proyecto** | `clean_project.py` | Script CLI para purgar `data/datalake/`, truncar las tablas de PostgreSQL, limpiar `batch/mlruns` y `mlflow.db`, y recrear los tópicos en Kafka preservando `data/raw/`. |

---

### 3.2. Vista Física (Nodos de Ejecución y Despliegue)

En su configuración actual, el sistema se despliega en una topología híbrida sobre la **Máquina Host Local** (Windows / Entorno Virtual Python 3.12) interconectada con una **Red de Contenedores Docker** definida en `docker-compose.yml`, compartiendo volúmenes persistentes en disco para PostgreSQL y MLflow.

```mermaid
flowchart LR
    subgraph HostNode["Nodo Host Local (Windows + Python 3.12 venv)"]
        direction TB
        P_SENSOR["Proceso Python:\nsensor_simulador.py"]
        P_LAKE["Proceso Python:\nraw_to_datalake.py"]
        P_SPEED["Proceso Python:\nanomaly_detector.py"]
        P_SCHED["Proceso Python:\nscheduler.py -> batch_daily_processor.py"]
        P_API["Servidor Uvicorn / FastAPI:\nquery_api.py (Puerto 0.0.0.0:8000)"]
        BROWSER["Navegador Web Cliente\n(Swagger UI / Grafana / MLflow UI)"]
        FS_LAKE[("Sistema de Archivos Host:\n./data/datalake/ & ./data/raw/")]
        FS_MLFLOW[("Volumen Host:\n./batch/mlruns & ./batch/mlflow.db")]
        FS_PG[("Volumen Host:\n./data/postgres")]
    end

    subgraph DockerNet["Red Docker Compose (lambda-architecture_default)"]
        direction TB
        C_ZOO["Contenedor: zookeeper\n(confluentinc/cp-zookeeper:7.4.0)\nPuerto interno: 2181/TCP"]
        C_KAFKA["Contenedor: kafka\n(confluentinc/cp-kafka:7.4.0)\nHost: 9092->9092/TCP | Interno: 29092/TCP"]
        C_INIT["Contenedor efímero: init-kafka\n(Crea tópicos ecg_raw y vital_signs)"]
        C_PG["Contenedor: postgres\n(postgres:15 - DB: medical_iot)\nHost: 5432->5432/TCP"]
        C_MLFLOW["Contenedor: mlflow\n(ghcr.io/mlflow/mlflow:latest)\nHost: 5001->5000/TCP"]
        C_GRAFANA["Contenedor: grafana\n(grafana/grafana:10.0.0)\nHost: 3000->3000/TCP"]
    end

    C_KAFKA <-->|"TCP 2181"| C_ZOO
    C_INIT -->|"PLAINTEXT kafka:29092"| C_KAFKA
    C_GRAFANA -->|"TCP postgres:5432"| C_PG

    P_SENSOR -->|"Kafka Protocol\nlocalhost:9092"| C_KAFKA
    C_KAFKA -->|"Kafka Protocol\nlocalhost:9092"| P_LAKE
    C_KAFKA -->|"Kafka Protocol\nlocalhost:9092"| P_SPEED

    P_LAKE -->|"Escritura Local I/O"| FS_LAKE
    FS_LAKE -->|"Lectura Local I/O"| P_SCHED

    P_SPEED <-->|"HTTP REST\nlocalhost:5001"| C_MLFLOW
    P_SPEED -->|"PostgreSQL TCP\nlocalhost:5432"| C_PG
    P_SCHED -->|"PostgreSQL TCP\nlocalhost:5432"| C_PG
    P_API <-->|"PostgreSQL TCP\nlocalhost:5432"| C_PG

    C_MLFLOW <-->|"Bind Mount"| FS_MLFLOW
    C_PG <-->|"Bind Mount"| FS_PG

    BROWSER -->|"HTTP GET :8000/docs"| P_API
    BROWSER -->|"HTTP :3000"| C_GRAFANA
    BROWSER -->|"HTTP :5001"| C_MLFLOW
```

#### Descripción de Nodos, Contenedores, Puertos y Protocolos

1. **Nodo Host Local (Entorno de Ejecución Python 3.12):**
   - Ejecuta los scripts de aplicación dentro del entorno virtual `./venv`: `sensor_simulador.py`, `raw_to_datalake.py`, `anomaly_detector.py`, `scheduler.py` (`batch_daily_processor.py`), `train_model.py` y opcionalmente la interfaz `main_launcher.py`.
   - **Servidor Web FastAPI (`serving/query_api.py`):** Corre directamente en el host sobre **Uvicorn** escuchando en `0.0.0.0:8000` (HTTP/REST) y se conecta a PostgreSQL vía `localhost:5432`.
   - **Almacenamiento Local (Data Lake y Raw):** El directorio `./data/raw/` almacena los binarios MIT-BIH (`100.dat`, `100.hea`) y `./data/datalake/` almacena las particiones diarias `raw_ecg.jsonl`.
2. **Nodos en Contenedores Docker (`docker-compose.yml`):**
   - **`zookeeper` (`confluentinc/cp-zookeeper:7.4.0`):** Coordina el broker Kafka en el puerto interno `2181/TCP`.
   - **`kafka` (`confluentinc/cp-kafka:7.4.0`):** Expone dos listeners: `PLAINTEXT://kafka:29092` para tráfico interno en la red Docker y `PLAINTEXT_HOST://localhost:9092` mapeado al puerto `9092` del host para los productores y consumidores Python.
   - **`init-kafka` (`confluentinc/cp-kafka:7.4.0`):** Contenedor de inicialización que espera 10 segundos tras el arranque de `kafka` y crea los tópicos `vital_signs` y `ecg_raw` (1 partición, factor de replicación 1).
   - **`postgres` (`postgres:15`):** Motor relacional con base de datos `medical_iot` (`POSTGRES_USER=admin`), expuesto en `localhost:5432` y montado en el volumen local `./data/postgres:/var/lib/postgresql/data`.
   - **`mlflow` (`ghcr.io/mlflow/mlflow:latest`):** Servidor de tracking y registro de modelos que escucha internamente en el puerto `5000` y se publica en el host en `http://localhost:5001`. Monta `./batch/mlruns:/mlruns` y `./batch/mlflow.db:/mlflow.db`.
   - **`grafana` (`grafana/grafana:10.0.0`):** Servidor de visualización publicado en `http://localhost:3000`, el cual consulta al contenedor `postgres` directamente por nombre DNS interno (`postgres:5432`).

---

### 3.3. Vista Dinámica (Escenario Funcional Principal)

El flujo funcional más representativo del sistema abarca el **ciclo extremo a extremo de la Arquitectura Lambda**: desde la emisión de un latido ECG en `sensor_simulador.py`, su bifurcación en Kafka hacia la **Speed Layer** (`anomaly_detector.py`) y la **Batch Layer** (`raw_to_datalake.py` + `batch_daily_processor.py`), hasta la consulta de la **Vista Clínica Unificada (Lambda Merge)** realizada por un usuario o sistema clínico en `GET /unified/{patient_id}` (`serving/query_api.py`).

```mermaid
sequenceDiagram
    autonumber
    actor Cliente as "Usuario / Cliente HTTP"
    participant Sensor as "data_sources/\nsensor_simulador.py"
    participant Kafka as "Apache Kafka\n(Tópico: ecg_raw)"
    participant Speed as "streaming/\nanomaly_detector.py"
    participant MLflow as "MLflow Server\n(models:/model_ecg)"
    participant LakeIngest as "streaming/\nraw_to_datalake.py"
    participant DataLake as "Data Lake Local\n(raw_ecg.jsonl)"
    participant Batch as "batch/scheduler.py &\nbatch_daily_processor.py"
    participant DB as "PostgreSQL (medical_iot)\ncardiac_anomalies & vitals_daily_batch"
    participant API as "serving/query_api.py\n(FastAPI :8000)"

    Note over Speed,MLflow: Fase de Inicialización de Speed Layer
    Speed->>MLflow: load_latest_model() -> MlflowClient.get_latest_versions("model_ecg")
    MLflow-->>Speed: Retorna artefacto IsolationForest (models:/model_ecg/v)
    Speed->>DB: DatabaseManager.init_table() -> CREATE TABLE IF NOT EXISTS cardiac_anomalies

    Note over Sensor,Kafka: 1. Ingesta Continua de Telemetría (100 Hz)
    Sensor->>Sensor: wfdb.rdrecord("data/raw/100") -> extrae señal canal 0
    loop Cada 0.01 segundos por muestra
        Sensor->>Kafka: producer.send("ecg_raw", {patient_id, ecg_value, timestamp})
    end

    par Bifurcación Ruta A: Speed Layer (Tiempo Real)
        Kafka-->>Speed: KafkaConsumer (auto_offset_reset="latest") entrega mensaje JSON
        Speed->>Speed: patient_buffers[p_id].append(ecg_value) en deque(maxlen=100)
        alt Ventana deslizante llena (len == 100)
            Speed->>Speed: model.predict(input_data.reshape(1, -1))
            Speed->>DB: db.save_anomaly() -> INSERT INTO cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly)
        end
    and Bifurcación Ruta B: Batch Layer (Data Lake & Consolidación)
        Kafka-->>LakeIngest: KafkaConsumer (auto_offset_reset="earliest", group="datalake-group")
        LakeIngest->>DataLake: Append-Only write en data/datalake/YYYY-MM-DD/raw_ecg.jsonl
        loop Cada 60 segundos (scheduler.py)
            Batch->>DataLake: Lee todas las líneas de raw_ecg.jsonl hacia pd.DataFrame
            Batch->>Batch: df.groupby("patient_id").agg(count, mean, max, min)
            Batch->>DB: INSERT INTO vitals_daily_batch ... ON CONFLICT (fecha, patient_id) DO UPDATE
        end
    end

    Note over Cliente,API: 2. Consulta Unificada en Serving Layer (Lambda Merge)
    Cliente->>API: GET /unified/PACIENTE-100
    API->>DB: SELECT fecha, total_muestras, promedio_ecg, max_ecg, min_ecg FROM vitals_daily_batch WHERE patient_id = 'PACIENTE-100' ORDER BY fecha DESC LIMIT 7
    DB-->>API: Retorna batch_history (Precisión Histórica)
    API->>DB: SELECT timestamp, ecg_value FROM cardiac_anomalies WHERE patient_id = 'PACIENTE-100' AND is_anomaly = true AND DATE(timestamp) = CURRENT_DATE ORDER BY timestamp DESC LIMIT 20
    DB-->>API: Retorna realtime_alerts (Inmediatez Speed Layer)
    API-->>Cliente: HTTP 200 JSON {patient_id, architecture_principle, clinical_view: {historical_trend_batch, critical_alerts_today_speed}}
```

#### Explicación Paso a Paso del Escenario

1. **Inicialización y Carga del Modelo:** Al arrancar `streaming/anomaly_detector.py`, la función `load_latest_model()` consulta `MlflowClient` en `http://localhost:5001` para descargar la versión más reciente del modelo `IsolationForest` (`model_ecg`) e inicializa la tabla `cardiac_anomalies` mediante `DatabaseManager.init_table()`.
2. **Simulación y Publicación del Flujo ECG:** `data_sources/sensor_simulador.py` carga el archivo clínico `data/raw/100` con `wfdb.rdrecord()` y transmite cada punto de señal hacia el tópico `ecg_raw` de Kafka a razón de 100 muestras por segundo (`time.sleep(0.01)`).
3. **Procesamiento en Tiempo Real (Speed Layer):** `streaming/anomaly_detector.py` consume los eventos más recientes de `ecg_raw` y los almacena en una cola circular `deque(maxlen=100)` por paciente. Al completar 100 muestras, ejecuta `model.predict(input_data)`: si el modelo devuelve `-1`, marca `is_anomaly = True`, imprime la alerta en consola y persiste el registro inmediatamente en `cardiac_anomalies`.
4. **Persistencia Inmutable y Procesamiento por Lotes (Batch Layer):** En paralelo, `streaming/raw_to_datalake.py` consume `ecg_raw` con política `earliest` y escribe cada evento en `data/datalake/YYYY-MM-DD/raw_ecg.jsonl`. Cada 60 segundos, `batch/scheduler.py` invoca a `batch/batch_daily_processor.py`, el cual carga el archivo `.jsonl` completo en un `DataFrame` de Pandas, calcula el total de muestras, media, máximo y mínimo del día por paciente, y actualiza la tabla `vitals_daily_batch` mediante `ON CONFLICT (fecha, patient_id) DO UPDATE`.
5. **Consulta Unificada (Lambda Merge en Serving Layer):** Cuando un cliente consulta `GET /unified/PACIENTE-100` en `serving/query_api.py`, la función `get_unified_view()` abre una conexión con `RealDictCursor` a PostgreSQL, consulta los últimos 7 días consolidados en `vitals_daily_batch` y las últimas 20 anomalías críticas del día actual en `cardiac_anomalies`, fusionando ambos resultados en un único objeto JSON bajo la clave `clinical_view`.

---

## 4. Propuesta de Mejora Pequeña

*(Nota: De acuerdo con las reglas de seguridad de esta entrega, esta mejora únicamente se diseña y documenta a continuación; **no** ha sido modificada ni aplicada en el código fuente).*

### 4.1. ¿Qué mejora se propone y en qué archivo(s) específico(s) aplicaría?
Se propone **unificar la variable de entorno de la ruta del Data Lake (`DATALAKE_PATH`) y parametrizar el identificador de paciente y ruta del registro clínico en el simulador de sensor**, aplicando cambios puntuales en tres archivos:
1. **`streaming/raw_to_datalake.py`** (línea 24): Reemplazar la ruta hardcodeada `DATALAKE_BASE = 'data/datalake'` por `DATALAKE_BASE = os.getenv("DATALAKE_PATH", "data/datalake")` para que coincida con la variable que ya utiliza `batch/batch_daily_processor.py`.
2. **`data_sources/sensor_simulador.py`** (líneas 27, 29 y 80-82): Extraer `RECORD_PATH` y `PATIENT_ID` desde variables de entorno (`os.getenv("RECORD_PATH", "data/raw/100")` y `os.getenv("PATIENT_ID", "PACIENTE-100")`) o argumentos de línea de comandos (`argparse`), completando el pendiente explícito dejado en el código.
3. **`.env.example`** (final del archivo): Documentar las variables opcionales `DATALAKE_PATH=data/datalake`, `RECORD_PATH=data/raw/100` y `PATIENT_ID=PACIENTE-100`.

### 4.2. ¿Qué problema actual atiende? (Evidencia en el Código Actual)
Al inspeccionar el código fuente actual se detectaron dos inconsistencias directas de configuración entre módulos:

1. **Desincronización de ruta del Data Lake entre Ingesta y Procesador Batch:**
   - En `batch/batch_daily_processor.py` (línea 20), la ruta del Data Lake se lee desde una variable de entorno:
     ```python
     DATALAKE_BASE = os.getenv("DATALAKE_PATH", 'data/datalake')
     ```
   - Sin embargo, en `streaming/raw_to_datalake.py` (línea 24), la misma ruta está fija (*hardcoded*) en el código:
     ```python
     DATALAKE_BASE = 'data/datalake'
     ```
   - **Problema:** Si en un despliegue se define `DATALAKE_PATH` en `.env` para apuntar a otro volumen o directorio, `raw_to_datalake.py` seguirá escribiendo en `data/datalake` mientras que `batch_daily_processor.py` buscará los archivos en `DATALAKE_PATH`, provocando que la Batch Layer reporte `"No hay datos en el Data Lake para la fecha..."` y deje de actualizar `vitals_daily_batch`.

2. **Configuración hardcodeada en el simulador que impide la concurrencia prometida:**
   - En `data_sources/sensor_simulador.py` (líneas 9-11), la documentación del módulo indica:
     > *"El diseño es capaz de escalar a múltiples instancias (N sensores). Al ejecutar varios scripts en paralelo con distintos 'patient_id', se simula un entorno hospitalario de alta concurrencia."*
   - Además, la línea 24 tiene el comentario `# --- CONFIGURACIÓN (Se moverá a .env en el Punto 6) ---`, pero en las líneas 27, 29 y 80-82 tanto `RECORD_PATH = 'data/raw/100'` como `patient_id="PACIENTE-100"` quedaron fijos sin leer `.env` ni argumentos CLI (`sys.argv`), por lo que ejecutar múltiples instancias en paralelo transmite exactamente el mismo `PACIENTE-100`.

### 4.3. ¿Cómo se comprobaría que funciona? (Plan de Verificación y Pruebas)

Para validar la mejora una vez implementada, se ejecutarían los siguientes pasos concretos:

1. **Prueba 1 — Consistencia de `DATALAKE_PATH` entre Ingesta y Batch Layer:**
   - **Acción:** Definir `DATALAKE_PATH=data/datalake_test` en el archivo `.env`, iniciar `python data_sources/sensor_simulador.py` y `python streaming/raw_to_datalake.py` durante 5 segundos, y posteriormente ejecutar `python batch/batch_daily_processor.py`.
   - **Resultado Esperado:** Se crea automáticamente el archivo `data/datalake_test/YYYY-MM-DD/raw_ecg.jsonl` y `batch_daily_processor.py` imprime `"Procesando N registros..."` y `"Capa Batch finalizada con éxito"`, insertando las métricas en la tabla `vitals_daily_batch` sin errores de archivo no encontrado.
2. **Prueba 2 — Simulación Multi-Paciente Concurrente sin Modificar Código:**
   - **Acción:** Ejecutar dos instancias del simulador en terminales separadas pasando distinto identificador de paciente (por ejemplo, `python data_sources/sensor_simulador.py --patient-id PACIENTE-100` y `python data_sources/sensor_simulador.py --patient-id PACIENTE-200`, o mediante variable de entorno `PATIENT_ID=PACIENTE-200`).
   - **Resultado Esperado:**
     - En la consola de `streaming/anomaly_detector.py`, el diccionario `patient_buffers` crea dos ventanas deslizantes independientes (`PACIENTE-100` y `PACIENTE-200`).
     - Al consultar `GET http://localhost:8000/unified/PACIENTE-100` y `GET http://localhost:8000/unified/PACIENTE-200` en la Serving Layer (`serving/query_api.py`), ambos endpoints devuelven código HTTP `200` con sus respectivos historiales en `historical_trend_batch` y alertas en `critical_alerts_today_speed`.
