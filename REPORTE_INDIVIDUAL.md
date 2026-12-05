# Reporte individual de mejora arquitectónica con apoyo de un LLM

> **Nota sobre verificación:** Todos los archivos, rutas, salidas de comandos, diagramas y resultados de prueba registrados en este documento corresponden a la inspección y ejecución real sobre la copia local del repositorio. Los elementos que no pudieron probarse (por ejemplo, Docker Desktop apagado durante las pruebas finales) se declaran explícitamente como `NO PROBADO` o `PENDIENTE`.

## 1. Datos de identificación y versión evaluada

| Dato                            | Información                                                                                                                                                                       |
| ------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Nombre de quien entrega         | `Saúl Isaac Jaime Partida`                                                                                                                                                        |
| Grupo y equipo, si aplica       | `Semiescolarizado`                                                                                                                                                                |
| Repositorio o copia evaluada    | `https://github.com/isaac22232/arquitectura_materia.git` (copia local en `C:\Users\Isaac\Desktop\Arquitectura\arquitectura_materia`, originada de `jrruiz68/lambda-architecture`) |
| Rama                            | `main`                                                                                                                                                                            |
| Commit inicial                  | `dfe5b77558e33b5f031c0d0f2b9b53c49bb91c28` (`2026-12-05`, estado base exacto del commit original `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` del `2026-09-08`)                     |
| Commit final                    | `174f9056fae7eb01a4a0935d9d898d2849d52b32` (`2026-12-05` — *"Implementar parametrizacion de DATALAKE_PATH y sensor multipaciente con pruebas unitarias"*)                         |
| Fecha de elaboración            | `2026-12-05`                                                                                                                                                                      |
| Agente/modelo y forma de acceso | Antigravity (agente de programación con lectura, edición y terminal integrada en entorno local)                                                                                   |
| Sistema operativo usado         | Microsoft Windows 11 Home — Versión `10.0.26300` (Build `26300`), Python `3.12.10` (64-bit)                                                                                       |

## 2. Resumen ejecutivo

- **Necesidad o problema observado:** Se detectaron dos inconsistencias concretas de configuración en la Arquitectura Lambda: (1) `streaming/raw_to_datalake.py` tenía la ruta del Data Lake hardcodeada como `'data/datalake'`, mientras que `batch/batch_daily_processor.py` ya la leía desde la variable de entorno `DATALAKE_PATH`, provocando desincronización entre ingesta y procesamiento Batch al personalizar la ruta; y (2) `data_sources/sensor_simulador.py` declaraba soporte para múltiples sensores concurrentes por paciente, pero tenía fijos `RECORD_PATH = 'data/raw/100'` y `patient_id = "PACIENTE-100"`, impidiendo simular múltiples pacientes sin modificar código fuente.

- **Mejora propuesta e implementada:** Se externalizó `DATALAKE_PATH` en `streaming/raw_to_datalake.py` (protegiendo contra valores vacíos o espacios), se parametrizaron `RECORD_PATH` y `PATIENT_ID` en `data_sources/sensor_simulador.py` tanto por variables de entorno como por argumentos CLI opcionales (`--patient-id`, `--record-path`) con validación de entradas vacías, se documentaron las tres variables opcionales en `.env.example`, y se añadió una suite de pruebas reproducible con `unittest` en `tests/test_config_mejora.py`.

- **Resultado comprobado:** Se verificó la sintaxis con `py_compile`, la interfaz CLI (`--help` y rechazo de `--patient-id "   "` con código de salida `2`), y se ejecutaron 4 pruebas automatizadas (`python -m unittest discover -s tests -v`, `Ran 4 tests in 3.248s — OK`) que confirmaron: escritura y lectura real sincronizada en un directorio temporal vía `DATALAKE_PATH`, cálculo exacto de agregaciones Batch con datos sintéticos (`PACIENTE-100`: count=3, mean=2.0, max=3.0, min=1.0; `PACIENTE-200`: count=2, mean=5.0, max=6.0, min=4.0), protección ante variables de entorno vacías y lectura real de `data/raw/100` vía `wfdb` generando payloads con `patient_id="PACIENTE-200"`.

- **Limitación más importante:** Durante la verificación final (`2026-12-04`), el demonio de Docker Desktop no se encontraba en ejecución (`failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine`), por lo que la prueba end-to-end contra Kafka real (`localhost:9092`), PostgreSQL real (`localhost:5432`) y FastAPI (`GET /unified/PACIENTE-200`) quedó `NO PROBADO` para la versión modificada; en las pruebas automatizadas `KafkaProducer`, `KafkaConsumer` y `psycopg2.connect` fueron sustituidos por dobles de prueba (`unittest.mock`).

## 3. Estado inicial y alcance

### 3.1 Estado del proyecto antes de intervenir

- **Commit y rama de partida:** Inicialmente, por una confusión con las instrucciones de la tarea, no había creado un repositorio propio en GitHub donde subir los cambios y realicé el diagnóstico, la implementación y las pruebas en local sobre el clon del repositorio original (`Z:\Arquitectura de software\lambda-architecture`, rama `master`, commit `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` del `Tue Sep 8 16:56:58 2026 -0600`, autor: José Emmanuel Sandoval Sánchez, mensaje: *"Correcion en Readme"*). Al detectar este inconveniente, creé mi repositorio propio en GitHub (`https://github.com/isaac22232/arquitectura_materia.git`, copia local en `C:\Users\Isaac\Desktop\Arquitectura\arquitectura_materia`, rama `main`) y migré el proyecto limpio respetando `.gitignore`, registrando el estado base exacto en el commit `dfe5b77558e33b5f031c0d0f2b9b53c49bb91c28` y los commits sucesivos por etapa hasta el commit de la mejora y pruebas (`174f9056fae7eb01a4a0935d9d898d2849d52b32`).

- **Cambios locales previos que se conservaron:**
  - `batch/train_model.py` (`M`): contenía el ajuste previo `skops_trusted_types=["sklearn.tree._tree.Tree"]` dentro de `mlflow.sklearn.log_model(...)` para compatibilidad con MLflow/Scikit-Learn en Python 3.12. Se conservó intacto.
  - `.env` (ignorado por Git): contiene credenciales locales funcionales (`DB_USER=admin`, `DB_PASSWORD=admin`). No se modificó ni se expone en commits.
  - Documentación y capturas previas sin seguimiento: `AVANCE_SABADO.md`, `Documentacion_Despliegue_Lambda_Architecture.docx`, `docs/Documentacion_Despliegue_Lambda_Architecture.docx` y `docs/screenshots/`. Se conservaron intactos.

- **Entorno donde se inspeccionó y ejecutó:**
  - Sistema operativo: Microsoft Windows 11 Home (`10.0.26300`).
  - Runtime: `Python 3.12.10` (64-bit) dentro del entorno virtual local `.\venv`.
  - Dependencias clave verificadas en `requirements.txt` y `venv`: `kafka-python-ng==2.2.2`, `wfdb` (`4.3.1` en `venv`, `4.1.2` en `requirements.txt`), `pandas` (`3.1.1`), `scikit-learn` (`1.9.1`), `mlflow` (`3.18.0`), `psycopg2-binary` (`2.9.13`), `fastapi` (`0.162.0`), `python-dotenv` (`1.2.4`).
  - Infraestructura Docker (`docker-compose.yml`): verificada operativa en despliegue anterior (`2026-11-05`), pero **apagada** al momento de las pruebas finales de esta mejora (`2026-12-04`).

- **Comportamiento inicial que se observó:**
  - En `streaming/raw_to_datalake.py` (línea 24) la constante era `DATALAKE_BASE = 'data/datalake'`, ignorando `DATALAKE_PATH` definido en entorno, mientras `batch/batch_daily_processor.py` (línea 20) sí usaba `os.getenv("DATALAKE_PATH", 'data/datalake')`.
  - En `data_sources/sensor_simulador.py` (líneas 24-29 y 80-82), un comentario pendiente señalaba `# --- CONFIGURACIÓN (Se moverá a .env en el Punto 6) ---`, pero `RECORD_PATH = 'data/raw/100'` y `run_sensor()` sin argumentos mantenían fijos el registro y `PACIENTE-100`.

### 3.2 Alcance de la mejora

- **Problema y evidencia:**
  - `streaming/raw_to_datalake.py:24` vs. `batch/batch_daily_processor.py:20` (desincronización de `DATALAKE_PATH`).
  - `data_sources/sensor_simulador.py:9-11, 24-29, 80-82` (concurrencia multi-paciente documentada pero bloqueada por valores hardcodeados).

- **Persona, proceso o calidad beneficiada:** Desarrolladores, docentes y estudiantes que prueben o desplieguen el proyecto, mejorando los atributos de **configurabilidad**, **consistencia entre capas** y **testabilidad** (permitiendo aislar pruebas con un Data Lake temporal y simular múltiples pacientes sin editar código).

- **Qué sí incluye:**
  - Lectura externalizada de `DATALAKE_PATH` en `streaming/raw_to_datalake.py` con respaldo seguro frente a cadenas vacías.
  - Lectura externalizada de `RECORD_PATH` y `PATIENT_ID` en `data_sources/sensor_simulador.py` más argumentos CLI opcionales (`--patient-id`, `--record-path`) con validación contra valores en blanco.
  - Documentación de las nuevas variables opcionales en `.env.example`.
  - Suite de pruebas reproducible en `tests/test_config_mejora.py` usando únicamente la biblioteca estándar (`unittest`).

- **Qué queda fuera:**
  - No se modificó `batch/batch_daily_processor.py`, `streaming/anomaly_detector.py`, `serving/query_api.py`, `main_launcher.py`, `clean_project.py` ni `docker-compose.yml`.
  - No se agregaron librerías externas nuevas a `requirements.txt`.
  - No se alteró el esquema de tablas en PostgreSQL ni el formato JSON de los eventos en Kafka (`patient_id`, `ecg_value`, `timestamp`).

- **Criterios de aceptación definidos antes de implementar:**
  1. Si `DATALAKE_PATH` se configura en el entorno (ej. directorio temporal), `streaming/raw_to_datalake.py` escribe en esa ruta y `batch/batch_daily_processor.py` lee y procesa esos mismos archivos `.jsonl`; si `DATALAKE_PATH` está ausente o vacío, ambos usan `"data/datalake"`.
  2. `data_sources/sensor_simulador.py` permite configurar `patient_id` y `record_path` mediante variables de entorno (`PATIENT_ID`, `RECORD_PATH`) o argumentos CLI (`--patient-id`, `--record-path`), rechazando cadenas vacías en CLI y conservando `"PACIENTE-100"` y `"data/raw/100"` por defecto.
  3. El arranque por defecto sin argumentos (como lo invoca `main_launcher.py`) permanece 100% compatible.

### 3.3 Decisión de diseño

| Alternativa considerada                                                                                                                         | Ventaja                                                                                                                                                                      | Costo o riesgo                                                                                                        | Decisión                                                                                                                    |
| ----------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| **Alternativa A:** Variables de entorno (`os.getenv`) + argumentos CLI opcionales (`argparse`) con valores por defecto idénticos a los actuales | Retrocompatible con `main_launcher.py`; permite lanzar N instancias paralelas desde terminal con `--patient-id` sin editar `.env` entre procesos; cero dependencias externas | Requiere mantener prioridad clara (CLI > variable de entorno > valor por defecto) y validar cadenas vacías            | **Elegida:** resuelve tanto el despliegue configurable por `.env` como la concurrencia multi-paciente en una misma máquina. |
| **Alternativa B:** Solo variables de entorno en `.env`, sin soporte de argumentos CLI                                                           | Menor cantidad de líneas modificadas en `sensor_simulador.py`                                                                                                                | Ejecutar dos sensores simultáneos obligaría a sobrescribir variables de entorno por shell o editar `.env` manualmente | **Descartada:** dificulta las pruebas concurrentes descritas en la cabecera de `sensor_simulador.py`.                       |

**Decisión final del estudiante/equipo:** Se autorizó implementar la **Alternativa A** acotada exclusivamente a `streaming/raw_to_datalake.py`, `data_sources/sensor_simulador.py` y `.env.example`, añadiendo en la revisión crítica protección contra variables/argumentos vacíos y pruebas reproducibles en `tests/test_config_mejora.py`.  

**Contratos o límites que se debían preservar:**
- Esquema de mensaje en Kafka (`ecg_raw`): `{"patient_id": str, "ecg_value": float, "timestamp": str}`.
- Estructura de particionado del Data Lake: `<DATALAKE_BASE>/YYYY-MM-DD/raw_ecg.jsonl`.
- Invocación sin argumentos desde `main_launcher.py` (`python -u data_sources/sensor_simulador.py` y `python -u streaming/raw_to_datalake.py`).
- Separación estricta de capas de la Arquitectura Lambda (Ingesta, Speed Layer, Batch Layer y Serving Layer).

## 4. Arquitectura antes y después

Las tres vistas siguientes representan la **versión final implementada** correspondiente al commit `174f9056fae7eb01a4a0935d9d898d2849d52b32` en la rama `main` de `https://github.com/isaac22232/arquitectura_materia.git`. La mejora no alteró la topología de despliegue ni la separación de responsabilidades de la Arquitectura Lambda, pero **unificó el contrato de configuración del Data Lake** y **habilitó la parametrización por entorno/CLI en la fuente de datos**, incorporando además una suite de pruebas automatizadas.

### 4.1 Vista estática: componentes y dependencias

```mermaid
flowchart TD
    subgraph Config["Configuración y Control (Raíz)"]
        ENV[".env / .env.example\n(DATALAKE_PATH, RECORD_PATH, PATIENT_ID,\nKAFKA_*, DB_*, MLFLOW_URI)"]
        LAUNCHER["main_launcher.py\n(GUI Command Center)"]
        CLEANER["clean_project.py\n(Reset de datos; ruta fija data/datalake)"]
    end

    subgraph DataSources["data_sources/"]
        RAW_FILES[("data/raw/100.dat & 100.hea\n(MIT-BIH)")]
        SENSOR["sensor_simulador.py\n[MODIFICADO: env + argparse\n--patient-id / --record-path]"]
    end

    subgraph Streaming["streaming/"]
        DATALAKE_INGEST["raw_to_datalake.py\n[MODIFICADO: lee DATALAKE_PATH\ncon fallback seguro]"]
        DETECTOR["anomaly_detector.py\n(Speed Layer - Isolation Forest)"]
    end

    subgraph Batch["batch/"]
        TRAIN["train_model.py\n(Entrenamiento MLflow;\ncambio previo conservado)"]
        SCHEDULER["scheduler.py\n(Orquestador cada 60s)"]
        BATCH_PROC["batch_daily_processor.py\n(Lee DATALAKE_PATH -> Pandas)"]
        JSONL_LAKE[("Data Lake JSONL\n<DATALAKE_PATH>/YYYY-MM-DD/raw_ecg.jsonl")]
    end

    subgraph Serving["serving/"]
        QUERY_API["query_api.py\n(FastAPI REST - Lambda Merge)"]
    end

    subgraph Tests["tests/ [NUEVO]"]
        TEST_SUITE["test_config_mejora.py\n(unittest + mocks Kafka/Postgres)"]
    end

    subgraph Infra["Servicios en docker-compose.yml"]
        KAFKA[["Apache Kafka\n(Tópico: ecg_raw)"]]
        MLFLOW[["MLflow Server\n(model_ecg)"]]
        POSTGRES[("PostgreSQL: medical_iot\ncardiac_anomalies / vitals_daily_batch")]
        GRAFANA[["Grafana Dashboard"]]
    end

    ENV -.->|"python-dotenv"| SENSOR
    ENV -.->|"python-dotenv"| DATALAKE_INGEST
    ENV -.->|"python-dotenv"| BATCH_PROC
    ENV -.->|"python-dotenv"| DETECTOR
    ENV -.->|"python-dotenv"| QUERY_API
    LAUNCHER -.->|"Subprocesos por defecto"| SENSOR
    LAUNCHER -.->|"Subprocesos por defecto"| DATALAKE_INGEST
    LAUNCHER -.->|"Subprocesos por defecto"| DETECTOR
    LAUNCHER -.->|"Subprocesos por defecto"| SCHEDULER
    LAUNCHER -.->|"Subprocesos por defecto"| QUERY_API

    RAW_FILES -->|"wfdb.rdrecord(record_path)"| SENSOR
    RAW_FILES -->|"wfdb.rdrecord()"| TRAIN
    TRAIN -->|"mlflow.sklearn.log_model"| MLFLOW

    SENSOR -->|"JSON {patient_id, ecg_value, timestamp}"| KAFKA
    KAFKA -->|"offset=earliest"| DATALAKE_INGEST
    KAFKA -->|"offset=latest"| DETECTOR

    DATALAKE_INGEST -->|"Append-Only"| JSONL_LAKE
    SCHEDULER -->|"subprocess.run"| BATCH_PROC
    JSONL_LAKE -->|"Lectura JSONL"| BATCH_PROC
    BATCH_PROC -->|"UPSERT vitals_daily_batch"| POSTGRES

    MLFLOW -->|"models:/model_ecg/v"| DETECTOR
    DETECTOR -->|"INSERT cardiac_anomalies"| POSTGRES
    POSTGRES -->|"SQL (psycopg2)"| QUERY_API
    POSTGRES -->|"SQL Time Series / Table"| GRAFANA

    TEST_SUITE -.->|"Importa y prueba"| SENSOR
    TEST_SUITE -.->|"Importa y prueba"| DATALAKE_INGEST
    TEST_SUITE -.->|"Importa y prueba"| BATCH_PROC
```

| Elemento del diagrama                   | Responsabilidad observada                                                          | Archivo, función o configuración                                           | Cambio realizado                                                                                                                                    |
| --------------------------------------- | ---------------------------------------------------------------------------------- | -------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sensor_simulador.py`                   | Lee registros MIT-BIH (`wfdb`) y publica telemetría ECG en Kafka (`ecg_raw`)       | `data_sources/sensor_simulador.py` (`run_sensor`, bloque `__main__`)       | **Sí:** lectura de `RECORD_PATH` y `PATIENT_ID` desde entorno con fallback seguro + argumentos CLI `--patient-id` y `--record-path` con validación. |
| `raw_to_datalake.py`                    | Consume `ecg_raw` (`earliest`) y escribe en formato append-only `.jsonl`           | `streaming/raw_to_datalake.py` (`DATALAKE_BASE`, `run_datalake_ingestion`) | **Sí:** reemplazo de ruta hardcodeada por lectura de `DATALAKE_PATH` con fallback seguro a `"data/datalake"`.                                       |
| `.env.example`                          | Plantilla documentada de variables de entorno del proyecto                         | `.env.example`                                                             | **Sí:** se añadieron `DATALAKE_PATH`, `RECORD_PATH` y `PATIENT_ID` como variables opcionales.                                                       |
| `test_config_mejora.py`                 | Valida configuración, CLI, fallback ante vacíos y sincronización Ingesta–Batch     | `tests/test_config_mejora.py` (`TestMejoraConfiguracionLambda`)            | **Sí (Nuevo):** suite `unittest` reproducible sin dependencias nuevas.                                                                              |
| `batch_daily_processor.py`              | Agrega lecturas diarias del Data Lake con Pandas y actualiza `vitals_daily_batch`  | `batch/batch_daily_processor.py` (`run_batch_processor`)                   | **No:** ya leía `DATALAKE_PATH`; se verificó su contrato en las pruebas.                                                                            |
| `anomaly_detector.py`                   | Speed Layer con ventana deslizante (`deque(maxlen=100)`) por `patient_id`          | `streaming/anomaly_detector.py` (`run_anomaly_detector`)                   | **No:** ya soportaba múltiples pacientes en `patient_buffers`.                                                                                      |
| `query_api.py`                          | Serving Layer FastAPI (`/realtime`, `/batch`, `/summary`, `/unified/{patient_id}`) | `serving/query_api.py` (`get_unified_view`)                                | **No:** se conservó la interfaz HTTP existente.                                                                                                     |
| `train_model.py`                        | Entrena `IsolationForest` y lo registra en MLflow                                  | `batch/train_model.py` (`train`)                                           | **No (en esta mejora):** se conservó intacto el cambio local previo (`skops_trusted_types`).                                                        |
| `main_launcher.py` / `clean_project.py` | GUI Tkinter de control / Script de limpieza de datos                               | `main_launcher.py`, `clean_project.py`                                     | **No:** quedaron fuera de alcance (`clean_project.py` se señala como hallazgo para iteración futura).                                               |

**Descripción y evidencia:** Todas las dependencias se confirmaron leyendo directamente cada archivo Python y `docker-compose.yml`. La relación clave corregida es el acoplamiento implícito de ruta entre `streaming/raw_to_datalake.py` y `batch/batch_daily_processor.py`, ahora unificado bajo la variable `DATALAKE_PATH`.

### 4.2 Vista física: despliegue y entorno de ejecución

La vista física **no cambió en su topología de nodos ni puertos** respecto al diseño base: los procesos Python y las pruebas ejecutan en el host Windows local, mientras que la infraestructura de mensajería, almacenamiento, tracking y visualización está definida en contenedores Docker (`docker-compose.yml`). Sin embargo, se distingue claramente qué estuvo activo durante las pruebas finales (`2026-12-04`) frente a lo definido en configuración.

```mermaid
flowchart TB
  subgraph Host["Equipo Host Local — Windows 11 Home (10.0.26300) + Python 3.12.10 (./venv)"]
    P_SENSOR["Proceso CLI / Python:\ndata_sources/sensor_simulador.py\n(Soporta N instancias con --patient-id)"]
    P_LAKE["Proceso Python:\nstreaming/raw_to_datalake.py"]
    P_BATCH["Procesos Python:\nbatch/scheduler.py -> batch_daily_processor.py"]
    P_SPEED["Proceso Python:\nstreaming/anomaly_detector.py"]
    P_API["Servidor FastAPI / Uvicorn:\nserving/query_api.py (:8000)"]
    P_TEST["Suite de pruebas (ACTIVA EN VERIFICACIÓN):\npython -m unittest discover -s tests -v"]
    FS_RAW[("Disco Host:\n./data/raw/100.{dat,hea}")]
    FS_LAKE[("Disco Host configurable:\n<DATALAKE_PATH>/YYYY-MM-DD/raw_ecg.jsonl\n(o TemporaryDirectory en pruebas)")]
  end

  subgraph Docker["Contenedores Docker Compose (docker-compose.yml) — APAGADOS EN PRUEBA FINAL 2026-12-04"]
    C_ZOO["zookeeper\n(cp-zookeeper:7.4.0 :2181)"]
    C_KAFKA["kafka + init-kafka\n(cp-kafka:7.4.0 :9092/:29092)"]
    C_PG[("postgres\n(postgres:15 :5432, DB medical_iot)")]
    C_MLFLOW["mlflow\n(ghcr.io/mlflow/mlflow:latest :5001->5000)"]
    C_GRAFANA["grafana\n(grafana/grafana:10.0.0 :3000)"]
  end

  P_SENSOR -->|"I/O Local (wfdb)"| FS_RAW
  P_LAKE -->|"I/O Local Append-Only"| FS_LAKE
  FS_LAKE -->|"I/O Local (Pandas)"| P_BATCH
  P_TEST -.->|"Ejecución real I/O + mocks de red"| FS_RAW
  P_TEST -.->|"Ejecución real I/O en tmpdir"| FS_LAKE

  P_SENSOR -.->|"Kafka TCP localhost:9092 (NO PROBADO tras cambio)"| C_KAFKA
  C_KAFKA -.->|"Kafka TCP localhost:9092 (NO PROBADO tras cambio)"| P_LAKE
  C_KAFKA -.->|"Kafka TCP localhost:9092 (NO PROBADO tras cambio)"| P_SPEED
  P_SPEED -.->|"HTTP localhost:5001 (NO PROBADO tras cambio)"| C_MLFLOW
  P_SPEED -.->|"PostgreSQL TCP :5432 (NO PROBADO tras cambio)"| C_PG
  P_BATCH -.->|"PostgreSQL TCP :5432 (NO PROBADO tras cambio)"| C_PG
  P_API -.->|"PostgreSQL TCP :5432 (NO PROBADO tras cambio)"| C_PG
  C_GRAFANA -.->|"PostgreSQL TCP postgres:5432"| C_PG
  C_KAFKA <-->|"TCP :2181"| C_ZOO
```

| Nodo o entorno | Elementos que ejecuta/aloja | Tecnología y versión confirmadas | Evidencia o estado |
|---|---|---|---|
| Host local Windows | `sensor_simulador.py`, `raw_to_datalake.py`, `batch_daily_processor.py`, `tests/test_config_mejora.py` y almacenamiento local (`data/raw`, `DATALAKE_PATH`) | Microsoft Windows 11 Home `10.0.26300`; Python `3.12.10` (`.\venv`); `wfdb`, `pandas`, `unittest` | **Confirmado y activo:** comprobado mediante `py_compile`, `--help` y `unittest` (`4/4 OK`). |
| Contenedores Docker (`zookeeper`, `kafka`, `init-kafka`, `postgres`, `mlflow`, `grafana`) | Servicios de mensajería, base de datos Serving, Model Registry y dashboard | Definidos en `docker-compose.yml` (`cp-kafka:7.4.0`, `postgres:15`, `grafana:10.0.0`, `mlflow:latest`) | **NO DISPONIBLE en prueba final (`2026-12-04`):** `docker info` falló porque el demonio Docker Desktop estaba apagado (`open //./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified`). |

**Descripción, diferencias entre entornos y evidencia:** La mejora no introduce nuevos nodos físicos ni nuevos puertos; únicamente permite desacoplar la ubicación física en disco del Data Lake mediante `DATALAKE_PATH` y ejecutar múltiples procesos independientes de `sensor_simulador.py` en el host local. Queda pendiente repetir la prueba de integración con Docker Desktop iniciado para validar la conectividad real TCP hacia Kafka (`:9092`) y PostgreSQL (`:5432`) con múltiples sensores simultáneos.

### 4.3 Vista dinámica: escenario en tiempo de ejecución

**Escenario elegido:** Ejecución configurada con `DATALAKE_PATH` personalizado y simulación multi-paciente (`PACIENTE-100` y `PACIENTE-200`), trazando tanto la emisión desde `sensor_simulador.py` con argumentos CLI como el recorrido completo de escritura/lectura sincronizada entre `raw_to_datalake.py` y `batch_daily_processor.py`.  

**Resultado esperado:** (1) `sensor_simulador.py` valida el argumento `--patient-id`, lee el archivo clínico real `data/raw/100` y emite payloads etiquetados con `PACIENTE-200`; (2) `raw_to_datalake.py` persiste los eventos bajo `<DATALAKE_PATH>/YYYY-MM-DD/raw_ecg.jsonl`; (3) `batch_daily_processor.py` lee exactamente esa misma ruta, calcula las agregaciones por paciente (`PACIENTE-100` y `PACIENTE-200`) y ejecuta `INSERT ... ON CONFLICT DO UPDATE` sobre `vitals_daily_batch`.  

**Resultado observado:** En la ejecución de `tests/test_config_mejora.py` (`2026-12-04`), la validación CLI, la lectura real de `data/raw/100` con `wfdb`, la escritura en `<tmpdir>/2026-12-04/raw_ecg.jsonl`, la lectura con Pandas y los parámetros calculados del `INSERT` (`(3, 2.0, 3.0, 1.0)` y `(2, 5.0, 6.0, 4.0)`) se comprobaron exitosamente. El transporte real por Kafka y la persistencia real en PostgreSQL fueron sustituidos por dobles de prueba (`MagicMock`) por indisponibilidad de Docker Desktop.

```mermaid
sequenceDiagram
  autonumber
  actor Operador as "Operador / Script de Prueba"
  participant CLI as "data_sources/sensor_simulador.py\n(argparse + run_sensor)"
  participant WFDB as "data/raw/100.{dat,hea}\n(wfdb.rdrecord)"
  participant Kafka as "Apache Kafka (ecg_raw)\n[Mock en unittest]"
  participant Ingest as "streaming/raw_to_datalake.py\n(DATALAKE_PATH)"
  participant Lake as "<DATALAKE_PATH>/YYYY-MM-DD/\nraw_ecg.jsonl (Disco real)"
  participant Batch as "batch/batch_daily_processor.py\n(DATALAKE_PATH + Pandas)"
  participant PG as "PostgreSQL (vitals_daily_batch)\n[Mock en unittest]"

  Operador->>CLI: python sensor_simulador.py --patient-id PACIENTE-200
  CLI->>CLI: Valida patient_id.strip() y record_path.strip() (error código 2 si vacío)
  CLI->>WFDB: wfdb.rdrecord(record_path)
  WFDB-->>CLI: Señal ECG canal 0 (float)
  CLI->>Kafka: producer.send("ecg_raw", {patient_id: "PACIENTE-200", ecg_value, timestamp})

  Kafka-->>Ingest: Entrega mensajes (PACIENTE-100 y PACIENTE-200)
  Ingest->>Ingest: Resuelve DATALAKE_BASE desde DATALAKE_PATH (o "data/datalake")
  Ingest->>Lake: Append-only write en <DATALAKE_BASE>/2026-12-04/raw_ecg.jsonl

  Operador->>Batch: run_batch_processor("2026-12-04")
  Batch->>Lake: Lee todas las líneas JSONL desde el mismo DATALAKE_PATH
  Lake-->>Batch: 5 registros (3 de PACIENTE-100, 2 de PACIENTE-200)
  Batch->>Batch: df.groupby("patient_id").agg(count, mean, max, min)
  Batch->>PG: INSERT INTO vitals_daily_batch ... ON CONFLICT DO UPDATE
  PG-->>Batch: commit() confirmado
```

**Descripción y evidencia por paso:**
- **Pasos 1–5:** Verificados en `test_sensor_simulador_cli_ayuda_y_validacion_vacio` y `test_sensor_simulador_variables_entorno_y_multipaciente` (el paso 2 se probó lanzando un subproceso real con `--patient-id "   "`, recibiendo código de salida `2`; los pasos 3–5 leyeron el archivo real `data/raw/100` emitiendo valores reales `float` con `"patient_id": "PACIENTE-200"` hacia `mock_producer`).
- **Pasos 6–14:** Verificados en `test_sincronizacion_datalake_ingesta_y_batch_con_datos_sinteticos`: `raw_to_datalake.py` escribió 5 líneas reales en disco temporal bajo `DATALAKE_PATH` y `batch_daily_processor.py` las leyó con Pandas, generando las tuplas esperadas `PACIENTE-100 -> (3, 2.0, 3.0, 1.0)` y `PACIENTE-200 -> (2, 5.0, 6.0, 4.0)` antes de invocar `conn.commit()`.

### 4.4 Correspondencia y efecto de la mejora

| Elemento o relación modificada | Vista estática | Vista física | Vista dinámica | Evidencia en código/prueba |
|---|---|---|---|---|
| `streaming/raw_to_datalake.py` (`DATALAKE_BASE`) | Ahora depende explícitamente de la variable `DATALAKE_PATH` en `.env` | Permite ubicar el Data Lake en cualquier ruta del disco local del host | Escribe en `<DATALAKE_PATH>/YYYY-MM-DD/raw_ecg.jsonl` alineado con el Batch | `streaming/raw_to_datalake.py:24`; `test_datalake_path_fallback_cuando_vacio_o_espacios` y `test_sincronizacion_datalake_ingesta_y_batch_con_datos_sinteticos` (`OK`) |
| `data_sources/sensor_simulador.py` (`run_sensor` + CLI) | Añade interfaz CLI (`argparse`) y lectura de `PATIENT_ID`/`RECORD_PATH` sin alterar su rol de productor | Permite lanzar múltiples procesos simultáneos en el host local | Valida parámetros antes de leer `wfdb` y etiqueta payloads con el `patient_id` recibido | `data_sources/sensor_simulador.py:16, 28-31, 47-48, 83-103`; `test_sensor_simulador_*` (`OK`) |
| `.env.example` | Documenta el contrato de configuración compartido | Sin cambios en nodos | Sin cambios en tiempo de ejecución | `.env.example:20-23` |
| `tests/test_config_mejora.py` | Nuevo módulo de pruebas que importa `sensor_simulador`, `raw_to_datalake` y `batch_daily_processor` | Se ejecuta localmente en el host con `TemporaryDirectory` | Simula el escenario Ingesta -> Data Lake -> Batch y CLI | `python -m unittest discover -s tests -v` (`4 tests OK`) |

**Coherencia entre las vistas:** Los nombres de archivos y símbolos (`sensor_simulador.py`, `raw_to_datalake.py`, `batch_daily_processor.py`, `DATALAKE_PATH`, `ecg_raw`, `vitals_daily_batch`) coinciden en las tres vistas. Cada componente lógico de la vista estática está asignado a su proceso local o contenedor correspondiente en la vista física y participa exactamente en el paso descrito en el diagrama de secuencia.  

**Pendientes o inferencias:**
- Se infiere (sin probar en ejecución viva tras el cambio) que `streaming/anomaly_detector.py` separará correctamente las ventanas deslizantes de `PACIENTE-100` y `PACIENTE-200` por el uso del diccionario `patient_buffers[p_id]` en `streaming/anomaly_detector.py:162-175`. Se comprobará arrancando Docker Compose y lanzando dos instancias de `sensor_simulador.py` con distintos `--patient-id`.

## 5. Implementación y cuidado de la arquitectura

### 5.1 Cambios realizados

| Archivo | Cambio realizado | Razón | Efecto arquitectónico esperado |
|---|---|---|---|
| `streaming/raw_to_datalake.py` | Reemplazo de `DATALAKE_BASE = 'data/datalake'` por `(os.getenv("DATALAKE_PATH") or "data/datalake").strip() or "data/datalake"` | Unificar el contrato `DATALAKE_PATH` con `batch_daily_processor.py` y evitar rutas vacías | Mantiene la responsabilidad de ingesta inmutable y elimina un acoplamiento rígido de ruta en disco. |
| `data_sources/sensor_simulador.py` | Externalización de `RECORD_PATH` y `DEFAULT_PATIENT_ID` desde entorno (con fallback ante vacíos), parametrización de `run_sensor(patient_id, record_path)` y bloque `argparse` con validación | Habilitar ejecución multi-paciente y selección de registros sin modificar código fuente | Expande la interfaz de entrada CLI/entorno del productor manteniendo intacto el contrato de mensajes hacia Kafka. |
| `.env.example` | Adición de bloque documentado con `DATALAKE_PATH`, `RECORD_PATH` y `PATIENT_ID` | Visibilidad y documentación de variables opcionales | Mejora la configurabilidad y claridad de despliegue. |
| `tests/test_config_mejora.py` | Creación de suite reproducible `unittest` con 4 pruebas (fallbacks vacíos, sincronización disco Ingesta–Batch con datos sintéticos, variables/payloads reales y validación CLI) | Dar evidencia verificable y repetible sin depender de Docker para las unidades de configuración | Añade cobertura automatizada sin introducir librerías externas ni alterar la arquitectura productiva. |

- **Responsabilidad que se mantuvo o se reasignó:** No se reasignó ninguna responsabilidad entre capas; cada módulo conserva su rol original dentro de la Arquitectura Lambda.
- **Interfaces/formato/configuración que se conservaron:** Se preservaron intactos el formato JSON publicado en `ecg_raw`, el particionado diario `YYYY-MM-DD/raw_ecg.jsonl`, los valores por defecto (`data/datalake`, `data/raw/100`, `PACIENTE-100`), las rutas REST de `serving/query_api.py` y el ajuste previo en `batch/train_model.py`.
- **Cambios descartados por quedar fuera de alcance:**
  - Modificar `clean_project.py` (línea 54 usa `BASE_DIR / "data" / "datalake"` fijo en lugar de `DATALAKE_PATH`).
  - Modificar `batch/batch_daily_processor.py` (línea 20 usa `os.getenv("DATALAKE_PATH", 'data/datalake')` sin protección contra cadena vacía).
  - Modificar `main_launcher.py` para añadir campos gráficos de `patient_id`.
- **Revisión del diff (`2026-12-04`):** Al realizar la revisión crítica del primer diff se detectó un **defecto real de caso límite**: `os.getenv("DATALAKE_PATH", "data/datalake")` devolvía `""` cuando la variable existía vacía en `.env`, lo que haría que `raw_to_datalake.py` escribiera fuera de `data/datalake` (en la raíz del proyecto), y `--patient-id "   "` habría enviado identificadores vacíos a Kafka. **Corrección aplicada:** se agregó normalización `.strip()` con fallback seguro para variables de entorno vacías y validación explícita con `parser.error(...)` en los argumentos CLI de `sensor_simulador.py`, cubriendo ambos casos en `tests/test_config_mejora.py`.

### 5.2 Pruebas y comprobaciones

| Comando o paso reproducible | Entorno | Resultado esperado | Resultado observado | Evidencia/archivo | Estado |
|---|---|---|---|---|---|
| `.\venv\Scripts\python.exe -m py_compile streaming/raw_to_datalake.py data_sources/sensor_simulador.py tests/test_config_mejora.py` *(desde raíz)* | Windows 11 `10.0.26300`, Python `3.12.10` | Código de salida `0` sin errores de sintaxis | Código de salida `0`, sin errores | Salida de terminal (`2026-12-04`) | **PASA** |
| `.\venv\Scripts\python.exe data_sources/sensor_simulador.py --help` *(desde raíz)* | Windows 11 `10.0.26300`, Python `3.12.10` | Mostrar uso con `--patient-id` y `--record-path` y valores por defecto | Mostró las opciones esperadas y código de salida `0` | Salida de terminal y `tests/test_config_mejora.py` | **PASA** |
| `.\venv\Scripts\python.exe -m unittest discover -s tests -v` *(desde raíz)* | Windows 11 `10.0.26300`, Python `3.12.10` (sin Docker; `KafkaProducer`, `KafkaConsumer` y `psycopg2.connect` mockeados) | `4 tests OK`: fallback de vacíos, sincronización de disco `raw_to_datalake` -> `batch_daily_processor` (`PACIENTE-100`: 3/2.0/3.0/1.0; `PACIENTE-200`: 2/5.0/6.0/4.0), emisión con `PACIENTE-200` y rechazo CLI vacío (código `2`) | `Ran 4 tests in 3.248s — OK` (con 2 `Pandas4Warning` propios internos de `wfdb/io/annotation.py`) | [`tests/test_config_mejora.py`](tests/test_config_mejora.py) | **PASA** *(pruebas unitarias y de integración en disco con dobles de red)* |
| `docker info --format '{{.ServerVersion}}'` y prueba end-to-end con Kafka/PostgreSQL/FastAPI reales para `PACIENTE-200` | Windows 11 `10.0.26300`, Docker Desktop | Contenedores activos y respuesta HTTP `200` en `GET /unified/PACIENTE-200` | Error: `failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine` (Docker Desktop apagado) | Salida de terminal (`2026-12-04`) | **NO PROBADO** *(bloqueado por servicio Docker apagado)* |

### 5.3 Portabilidad y diferencias entre sistemas operativos

`No se realizaron cambios de portabilidad exclusivos de un sistema operativo.` La mejora aborda configurabilidad y consistencia de rutas entre módulos; sin embargo, se verificó en Windows 11 cuidando el uso de `os.path.join` y rutas relativas portables. Adicionalmente, en el despliegue previo (`2026-11-05`) se constató que las consolas de Windows (`cp1252`) requieren `PYTHONIOENCODING=utf-8` al imprimir emojis en scripts como `batch/train_model.py`, y que las pruebas con `wfdb` bajo `pandas 3.1.1` en el `venv` emiten advertencias de deprecación `Pandas4Warning` internas de la librería `wfdb` (sin afectar la ejecución).

| Entorno probado | Versión | Comando/caso | Resultado | Evidencia |
|---|---|---|---|---|
| Windows 11 Home (64-bit) + Python 3.12.10 | `10.0.26300` / Python `3.12.10` | `.\venv\Scripts\python.exe -m unittest discover -s tests -v` | **PASA** (4/4 pruebas en `3.248s`) | Salida de terminal (`2026-12-04`) |
| Linux / macOS | `NO PROBADO` | No ejecutado en este equipo | **NO PROBADO** | Limitación de entorno local (solo se dispone de Windows 11) |

## 6. Uso del agente de LLM

| Tarea solicitada | Qué contexto/instrucción le diste | Qué generó o modificó | Qué verificaste y qué corregiste |
|---|---|---|---|
| Exploración inicial y elaboración de `AVANCE_SABADO.md` | Reglas estrictas de solo lectura, comandos Git permitidos y solicitud de 3 vistas Mermaid + 1 propuesta pequeña | Creó `AVANCE_SABADO.md` con vistas estática, física y dinámica y la propuesta de unificar `DATALAKE_PATH` y parametrizar `sensor_simulador.py` | Confirmé con `git status --short` que ningún archivo fuente fue alterado y verifiqué rutas, puertos y líneas citadas |
| Planeación antes de editar | Pedí un plan detallado y lista exacta de archivos antes de tocar código | Presentó plan de 4 pasos afectando solo `raw_to_datalake.py`, `sensor_simulador.py` y `.env.example` | Revisé el alcance, aprobé el plan y solicité documentar el porqué de cada modificación y elemento nuevo |
| Implementación y pruebas iniciales | Autorización para ejecutar el plan y registrar entorno, comandos y resultados | Editó los 3 archivos y ejecutó prueba controlada ante el bloqueo de Docker apagado | Revisé el `git diff` completo y la salida de los comandos ejecutados |
| Revisión crítica y entrega final (`REPORTE_INDIVIDUAL.md`) | Revisar el cambio, corregir hallazgos, actualizar las 3 vistas y completar el reporte individual con la plantilla oficial | Detectó y corrigió el caso límite de variables/argumentos vacíos, creó la suite reproducible `tests/test_config_mejora.py` y generó `REPORTE_INDIVIDUAL.md` | Verifiqué la ejecución de los 4 tests (`OK`), la separación entre lo probado y lo `NO PROBADO` (Docker), y el estado del commit final |

- **Una sugerencia del agente que acepté:** Añadir validación ante cadenas vacías/espacios tanto en `os.getenv(...)` como en `--patient-id` / `--record-path`, y persistir la comprobación como suite `unittest` en `tests/test_config_mejora.py` para que sea reproducible sin librerías externas.
- **Una sugerencia que adapté o rechacé:** Se mantuvo fuera de alcance modificar `clean_project.py` y `batch/batch_daily_processor.py` para respetar el límite acotado de la mejora y no expandir el diff innecesariamente.
- **Cómo comprobé que el agente trabajó sobre mi repositorio y versión:** Las salidas mostraron la ruta exacta `Z:\Arquitectura de software\lambda-architecture`, la rama `master`, el commit `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf`, el diff previo en `batch/train_model.py` y el archivo real `data/raw/100.dat` leído durante los tests.
- **Información que no se compartió con el agente:** No se solicitaron ni se incluyeron claves productivas ni credenciales reales en `.env.example`, en el código ni en este reporte (`NO APLICA` para secretos externos; el proyecto usa credenciales locales de ejemplo de `docker-compose.yml`).

## 7. Reflexión individual

1. **¿Qué entendiste sobre la arquitectura que no tenías claro antes?** Que en una Arquitectura Lambda el acoplamiento silencioso no siempre está en las APIs ni en los brokers de mensajes, sino en contratos implícitos de configuración como la ruta física del Data Lake (`DATALAKE_PATH`): si la ingesta (`streaming/raw_to_datalake.py`) y el procesamiento histórico (`batch/batch_daily_processor.py`) no leen exactamente la misma variable de entorno, la Capa Batch queda desconectada del Master Dataset sin lanzar una excepción fatal.
2. **¿Qué decisión de diseño tomaste o defendiste personalmente?** Mantener compatibilidad retroactiva total (valores por defecto idénticos a los originales) combinando variables de entorno y argumentos CLI opcionales en `sensor_simulador.py`, de modo que `main_launcher.py` siga funcionando sin cambios mientras un usuario desde terminal puede lanzar múltiples sensores concurrentes con `--patient-id`.
3. **¿Qué evidencia te permite decir que la mejora funciona o qué te impide afirmarlo todavía?** Los 4 casos de `tests/test_config_mejora.py` confirman con datos sintéticos verificables que la escritura en disco, la lectura con Pandas, la validación CLI y la generación de payloads reales con `wfdb` funcionan correctamente; sin embargo, no puedo afirmar aún que la integración completa en red (Kafka real -> Speed Layer + Data Lake -> PostgreSQL -> FastAPI `/unified/PACIENTE-200`) haya sido revalidada tras el cambio porque Docker Desktop estaba detenido.
4. **¿Qué límite o riesgo arquitectónico revisarías en una siguiente iteración?** Unificar `DATALAKE_PATH` también en `clean_project.py` (que todavía apunta de forma fija a `data/datalake`) y replicar la protección contra cadenas vacías en `batch/batch_daily_processor.py`, además de ejecutar una prueba de integración real con Docker activo y dos sensores simultáneos.
5. **¿Qué harías distinto al trabajar con un agente la próxima vez?** Crear y vincular mi repositorio/fork propio en GitHub desde el inicio (en lugar de trabajar únicamente sobre una copia local sin remoto propio), definir desde el principio un archivo de pruebas unitarias dentro del repositorio (`tests/`) antes de editar y verificar que Docker Desktop esté iniciado antes de la sesión de cierre para completar tanto pruebas unitarias como de integración en un solo ciclo.

## 8. Reproducción y archivos de entrega

Instrucciones reproducibles en Windows (PowerShell) para comprobar la mejora sin necesidad de credenciales ni servicios Docker activos:

1. **Prerrequisitos:** Windows 10/11 con Python `3.12` y el entorno virtual `./venv` creado e instalado según `README.md` (`py -3.12 -m venv venv` y `pip install -r requirements.txt`). Verificar que existan `data/raw/100.dat` y `data/raw/100.hea`.
2. **Preparación de variables (sin secretos):** No es obligatorio editar `.env` para las pruebas automatizadas; como referencia de variables opcionales seguras ver `.env.example` (`DATALAKE_PATH=data/datalake`, `RECORD_PATH=data/raw/100`, `PATIENT_ID=PACIENTE-100`).
3. **Directorio y comandos exactos:**
   ```powershell
   cd "Z:\Arquitectura de software\lambda-architecture"
   .\venv\Scripts\python.exe -m py_compile streaming/raw_to_datalake.py data_sources/sensor_simulador.py tests/test_config_mejora.py
   .\venv\Scripts\python.exe data_sources/sensor_simulador.py --help
   .\venv\Scripts\python.exe -m unittest discover -s tests -v
   ```
4. **Señal de resultado esperado:** `py_compile` devuelve código `0`, `--help` muestra `--patient-id` y `--record-path`, y `unittest` concluye con `Ran 4 tests in ...s` seguido de `OK`.
5. **Limpieza:** Las pruebas usan `tempfile.TemporaryDirectory()`, por lo que no dejan archivos residuales en disco ni modifican `data/datalake` ni `data/raw`.
6. **Límites que no se pudieron reproducir en esta sesión:** Para validar el flujo completo con Kafka, PostgreSQL y FastAPI reales, será necesario iniciar Docker Desktop, ejecutar `docker-compose up -d`, levantar los procesos del `README.md` y lanzar dos instancias de `sensor_simulador.py` (`--patient-id PACIENTE-100` y `--patient-id PACIENTE-200`), consultando luego `GET http://localhost:8000/unified/PACIENTE-200`.

### Comando sugerido para sincronizar con GitHub

```powershell
cd "C:\Users\Isaac\Desktop\Arquitectura\arquitectura_materia"
git push -u origin main
```

### Lista de archivos enlazados

- [Ingestor Data Lake modificado](streaming/raw_to_datalake.py)
- [Simulador de sensor modificado](data_sources/sensor_simulador.py)
- [Plantilla de variables de entorno actualizada](.env.example)
- [Suite reproducible de pruebas](tests/test_config_mejora.py)
- [Avance previo y propuesta arquitectónica](AVANCE_SABADO.md)
- [Reporte individual final](REPORTE_INDIVIDUAL.md)
- Commit inicial (base en copia): `dfe5b77558e33b5f031c0d0f2b9b53c49bb91c28` *(ref. original `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf`)*
- Commit final de código y pruebas: `174f9056fae7eb01a4a0935d9d898d2849d52b32`

## 9. Lista de revisión antes de entregar

- [x] El reporte identifica el commit final y el entorno realmente usado. *(Nota: completar nombre/grupo en la Sección 1 antes de entregar).*
- [x] La vista estática muestra responsabilidades y dependencias rastreables al código.
- [x] La vista física separa los nodos/entornos reales y no confunde componente con contenedor Docker.
- [x] La vista dinámica explica un escenario observable en tiempo de ejecución.
- [x] Las tres vistas describen la misma versión y usan nombres coherentes.
- [x] Cada caja y relación importante tiene evidencia o está marcada como pendiente/inferencia.
- [x] La mejora y sus exclusiones están delimitadas.
- [x] Los criterios de aceptación se relacionan con pruebas ejecutadas.
- [x] Los resultados no probados y las limitaciones se declaran claramente.
- [x] Los cambios previos del repositorio se conservaron y los cambios propios se identifican.
- [x] Revisé personalmente los diagramas, el diff, las pruebas y las conclusiones. 
- [x] El reporte incluye mi análisis individual aunque la implementación sea compartida.