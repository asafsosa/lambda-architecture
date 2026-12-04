# Avance del sábado · propuesta de mejora y arquitectura inicial

> **Objetivo:** dejar listo un cambio pequeño y verificable para implementar la próxima semana. No se espera entregar aquí la mejora terminada. Llena los campos con datos del repositorio y marca como `PENDIENTE` lo que todavía no hayas podido confirmar.

## 1. Identificación y estado de partida

| Dato | Información |
|---|---|
| Nombre | Asaf Neftaly Sosa Ramírez |
| Grupo/equipo | Individual · Ingeniería de Software (UAZ) |
| Repositorio/ruta de trabajo | `https://github.com/jrruiz68/lambda-architecture` · copia local `C:\Users\asafn\projects\college\lambda-architecture` |
| Rama y commit inicial | Rama `master` · commit base `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (punto de control de cambios previos en rama `laboratorio-llm`: `3fece0d3c554ce729b84853c7dd7bcfef3f81313`) |
| Sistema operativo y versión | Microsoft Windows `[Versión 10.0.26300.9974]` (Windows 11) |
| Agente y forma de acceso | Gemini (interfaz web conversacional con adjuntos). Comprobada lectura de código/configuración y análisis de `git diff`; sin terminal ni escritura directa en disco (operación local manual por el estudiante). |
| Cambios locales previos a conservar | Cambio `load_dotenv()` -> `load_dotenv(override=True)` en 5 archivos (`batch/batch_daily_processor.py`, `data_sources/sensor_simulador.py`, `serving/query_api.py`, `streaming/anomaly_detector.py`, `streaming/raw_to_datalake.py`), verificado con `git diff`. |

## 2. Arquitectura actual antes del cambio

Los diagramas representan lo que se encontró en el commit `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (con el ajuste previo `load_dotenv(override=True)`).

### Vista estática · módulos, responsabilidades e interfaces

```mermaid
flowchart LR
  RAWDATA[("Dataset MIT-BIH
data/raw/100.{dat,hea}")] --> SIM["data_sources/sensor_simulador.py
(run_sensor)"]
  SIM -->|"JSON: patient_id, ecg_value, timestamp
KafkaProducer -> topic ecg_raw"| KAFKA["Apache Kafka
topic: ecg_raw"]

  KAFKA -->|"KafkaConsumer
auto_offset_reset=earliest
group: datalake-group"| INGEST["streaming/raw_to_datalake.py
(run_datalake_ingestion)"]
  INGEST -->|"Append JSONL"| LAKE[("Data Lake local
data/datalake/YYYY-MM-DD/raw_ecg.jsonl")]
  LAKE -->|"Lectura JSONL + Pandas groupby"| BATCH["batch/batch_daily_processor.py
(run_batch_processor)"]
  BATCH -->|"UPSERT vitals_daily_batch"| PG[("PostgreSQL
BD: medical_iot")]

  KAFKA -->|"KafkaConsumer
auto_offset_reset=latest"| SPEED["streaming/anomaly_detector.py
(run_anomaly_detector)"]
  MLFLOW["MLflow Registry
model_ecg (Isolation Forest)"] -->|"load_latest_model()"| SPEED
  SPEED -->|"INSERT cardiac_anomalies
(DatabaseManager)"| PG

  PG -->|"SELECT batch + speed
RealDictCursor"| API["serving/query_api.py
(FastAPI: /realtime, /batch, /summary, /unified/{id})"]
```

**Evidencia en archivos/funciones:**
- `data_sources/sensor_simulador.py` (`run_sensor`): lee `data/raw/100` con `wfdb.rdrecord` y publica en `ecg_raw` vía `KafkaProducer`.
- `streaming/raw_to_datalake.py` (`run_datalake_ingestion`): consume `ecg_raw` con `auto_offset_reset='earliest'` y escribe en `data/datalake/YYYY-MM-DD/raw_ecg.jsonl`.
- `batch/batch_daily_processor.py` (`run_batch_processor`): agrupa `raw_ecg.jsonl` con Pandas por `patient_id` y hace `UPSERT` en `vitals_daily_batch`.
- `streaming/anomaly_detector.py` (`load_latest_model`, `DatabaseManager`, `run_anomaly_detector`): consume `ecg_raw` (`latest`), aplica `model_ecg` en ventanas de 100 muestras e inserta en `cardiac_anomalies`.
- `serving/query_api.py` (`get_realtime_view`, `get_batch_view`, `get_summary`, `get_unified_view`): expone consultas REST y fusión Lambda en `/unified/{patient_id}`.

**Pendientes:** Inspeccionar el código interno de `batch/train_model.py`, `batch/scheduler.py` y `main_launcher.py` (presentes en `git ls-files` y `README.md`, no revisados en este avance).

### Vista física · entornos y despliegue

```mermaid
flowchart TB
  subgraph HOST["Equipo local: Windows 11 (10.0.26300.9974) · venv Python 3.12.1"]
    SIM["sensor_simulador.py"]
    INGEST["raw_to_datalake.py"]
    SPEED["anomaly_detector.py"]
    BATCH["batch_daily_processor.py"]
    API["query_api.py (Uvicorn :8000)"]
    FS[("Sistema de archivos local
data/raw/ · data/datalake/
batch/mlflow.db · batch/mlruns/")]
  end

  subgraph DOCKER["Docker Engine 29.10.1 / Compose v5.8.1"]
    ZK["zookeeper
cp-zookeeper:7.4.0 (:2181)"]
    KAFKA["kafka
cp-kafka:7.4.0 (:9092)"]
    INIT["init-kafka
(crea topics vital_signs y ecg_raw)"]
    PG[("postgres
postgres:15 (:5432)")]
    MLF["mlflow
ghcr.io/mlflow/mlflow (:5001->5000)"]
    GRAF["grafana
grafana:10.0.0 (:3000)"]
  end

  SIM & INGEST & SPEED -->|"localhost:9092"| KAFKA
  INIT -->|"kafka:29092"| KAFKA
  KAFKA -->|"zookeeper:2181"| ZK
  SPEED -->|"http://localhost:5001"| MLF
  SPEED & BATCH & API -->|"localhost:5432"| PG
  GRAF -->|"postgres:5432"| PG
  SIM & INGEST & BATCH --> FS
```

**Dónde se ejecuta cada elemento y evidencia:** Scripts Python ejecutados localmente en Windows 11 dentro de `venv` (`Python 3.12.1`). Servicios de soporte confirmados en `docker-compose.yml` y verificados activos mediante `docker ps`: `lambda-architecture-kafka-1`, `lambda-architecture-zookeeper-1`, `lambda-architecture-postgres-1`, `lambda-architecture-mlflow-1` y `lambda-architecture-grafana-1`.  
**Pendientes:** Confirmar si `grafana` tiene dashboards aprovisionados automáticamente o solo configuración manual según `README.md`.

### Vista dinámica · recorrido de un escenario existente

**Escenario:** Envío continuo de muestras ECG desde `sensor_simulador.py` hasta su persistencia en Batch/Speed y consulta mediante `GET /unified/PACIENTE-100`.  
**Resultado esperado:** Cada muestra se publica en `ecg_raw`, se almacena en el Data Lake diario para agregación en `vitals_daily_batch` y se evalúa en ventana de 100 muestras para `cardiac_anomalies`, devolviendo ambas vistas en `/unified/PACIENTE-100`.

```mermaid
sequenceDiagram
  participant Sim as sensor_simulador.py
  participant Kafka as Kafka (ecg_raw)
  participant Lake as raw_to_datalake.py
  participant Batch as batch_daily_processor.py
  participant Speed as anomaly_detector.py
  participant PG as PostgreSQL (medical_iot)
  participant API as query_api.py (:8000)
  participant Cli as Cliente HTTP / Swagger

  Sim->>Kafka: Envía JSON {patient_id, ecg_value, timestamp} cada 0.01s
  par Rama Batch
    Kafka->>Lake: Consume con offset earliest
    Lake->>Lake: Append en data/datalake/YYYY-MM-DD/raw_ecg.jsonl
    Batch->>Batch: Lee JSONL y agrupa por patient_id
    Batch->>PG: UPSERT en vitals_daily_batch
  and Rama Speed
    Kafka->>Speed: Consume con offset latest
    Speed->>Speed: Ventana deslizante (100 muestras) + model_ecg
    Speed->>PG: INSERT en cardiac_anomalies
  end
  Cli->>API: GET /unified/PACIENTE-100
  API->>PG: SELECT vitals_daily_batch + cardiac_anomalies
  PG-->>API: Registros históricos y alertas del día
  API-->>Cli: JSON unificado (Lambda Merge)
```

**Evidencia y resultado observado:** Relación verificada estáticamente en los cinco scripts de Python y `docker-compose.yml`. Contenedores Docker activos confirmados con `docker ps`.  
**Pendientes:** Ejecutar una corrida controlada del simulador sin editar código ni contaminar `ecg_raw` (objetivo de la mejora).

## 3. Problema o oportunidad

- **Necesidad concreta:** Permitir controlar paciente, límite de muestras, intervalo entre envíos y tópico destino del simulador desde la terminal sin editar código fuente.
- **Evidencia observada:** En `data_sources/sensor_simulador.py`, aunque el docstring indica que el diseño escala a múltiples `patient_id`, la función `run_sensor(patient_id="PACIENTE-100")` se invoca sin parámetros en `__main__`, usa un ciclo infinito `while True` con `time.sleep(0.01)` fijo y envía sin distinguir muestras intentadas de envíos confirmados ni cerrar explícitamente el productor.
- **A quién o qué beneficia:** A desarrolladores y estudiantes que realizan pruebas repetibles, demos multi-paciente o depuración del bus Kafka (atributos de **probabilidad de prueba / testability** y **operabilidad**).
- **Por qué importa para este proyecto:** Permite generar escenarios reproducibles y acotados sin editar archivos rastreados por Git ni contaminar el tópico principal `ecg_raw`.
- **Tipo:** Funcionalidad acotada / pruebas / operabilidad.

## 4. Propuesta de mejora pequeña

- **Qué sí se cambiará:** Agregar interfaz CLI en `data_sources/sensor_simulador.py` (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), validación estricta de argumentos, reporte diferenciado de muestras intentadas/confirmadas/fallidas, cierre seguro (`flush` y `close`) y pruebas unitarias en `tests/test_sensor_simulador.py` con productor falso.
- **Qué queda fuera:** No se modifican el formato JSON del mensaje, los consumidores (`raw_to_datalake.py`, `anomaly_detector.py`), el modelo ML en MLflow, el procesamiento batch, la API FastAPI, `docker-compose.yml` ni la resolución relativa de `RECORD_PATH`.
- **Archivos o componentes que podrían cambiar:** `data_sources/sensor_simulador.py` (modificación) y `tests/test_sensor_simulador.py` (nuevo).
- **Interfaces, formatos o responsabilidades que se deben conservar:** Esquema JSON `{"patient_id", "ecg_value", "timestamp"}`, comportamiento por defecto sin argumentos (`PACIENTE-100`, continuo, `0.01s`, tópico `ecg_raw`) y `load_dotenv(override=True)`.
- **Efecto previsto en la vista estática:** Se añaden utilidades internas de parseo/validación dentro de `sensor_simulador.py` y un módulo de pruebas unitarias; no cambian las conexiones entre capas.
- **Efecto previsto en la vista física:** Sin cambios (el simulador sigue corriendo en Windows `venv` conectándose a Kafka en `localhost:9092`).
- **Efecto previsto en la vista dinámica:** Se añade un flujo de ejecución acotada con terminación automática tras `--max-samples`, confirmación por envío (`future.get`) y liberación ordenada de recursos.
- **Riesgo principal y cómo reducirlo:** Romper la invocación tradicional sin banderas o introducir latencia inesperada al confirmar cada mensaje; se mitiga manteniendo los valores por defecto exactos, validando con pruebas unitarias y documentando el acuse síncrono.

### Criterios de aceptación y comprobación

| Criterio observable | Cómo se comprobará | Entorno requerido | Resultado esperado |
|---|---|---|---|
| Comportamiento por defecto preservado y parseo/validación de CLI | `python -m unittest discover -s tests -v` | Windows 11, Python 3.12.1 (`venv`) | Todas las pruebas unitarias pasan (defaults, argumentos válidos e inválidos, productor falso). |
| Argumento inválido rechazado con mensaje claro | `python data_sources/sensor_simulador.py --max-samples 0` | Windows 11, Python 3.12.1 (`venv`) | Salida con error descriptivo de `argparse` y código de salida distinto de 0. |
| Ejecución de dos pacientes distintos en modo acotado contra Kafka sin editar código | Invocar con `--patient-id PRUEBA-A` y `PRUEBA-B`, `--max-samples 5`, `--topic ecg_raw_test` | Windows 11 + Kafka activo en Docker (`localhost:9092`) | Ambos procesos envían 5 muestras confirmadas, 0 fallidas y terminan limpiamente. |

## 5. Decisión y pendientes

- **Propuesta que acuerda implementar el equipo/estudiante:** Reto A — Simulador controlable por CLI en `data_sources/sensor_simulador.py` con pruebas unitarias en `tests/test_sensor_simulador.py`.
- **Motivo de la elección frente a alternativas:** Frente al Reto C (endpoints de salud en FastAPI) y Reto B (rutas portables), el Reto A concentra el cambio en un único componente de entrada, no requiere instalar librerías nuevas (`argparse` y `unittest` son parte de la biblioteca estándar) y permite comprobación tanto aislada como contra el Kafka real ya levantado en Docker.
- **Pregunta que se resolverá antes de editar código:** Confirmar que Kafka en Docker acepta creación automática del tópico de prueba `ecg_raw_test` para no contaminar `ecg_raw`.
- **Siguiente acción concreta para la semana 2:** Crear rama `laboratorio-llm`, resguardar en un commit los 5 ajustes previos `load_dotenv(override=True)`, implementar los argumentos CLI en `sensor_simulador.py` y ejecutar las 4 comprobaciones definidas.
- **Estimación personal de tiempo disponible:** 2 a 3 horas para implementación, pruebas, revisión del diff y documentación final.

## 6. Revisión de este avance

- [x] Confirmé rama, commit y cambios que no debo sobrescribir.
- [x] Las vistas describen el sistema actual y tienen evidencia, o señalan claramente lo pendiente.
- [x] El problema está sustentado y no es solamente una idea del agente.
- [x] La propuesta cabe en el tiempo disponible y tiene exclusiones explícitas.
- [x] Sé qué pruebas o comprobaciones usaré.
- [x] Sé qué responsabilidades, interfaces o flujos deben preservarse.
