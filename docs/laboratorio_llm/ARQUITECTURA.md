# Mapa de arquitectura · Sistema Medical IoT (Arquitectura Lambda)

> Este documento describe la arquitectura real observada en el repositorio `lambda-architecture` (rama `laboratorio-llm`, versión final tras implementar el Reto A en `data_sources/sensor_simulador.py`). Cada componente y relación está respaldado por código o configuración inspeccionados; lo no inspeccionado se marca explícitamente como `PENDIENTE`.

## 1. Propósito del sistema y mapa de archivos clave

El proyecto implementa una **Arquitectura Lambda** aplicada al monitoreo de señales de electrocardiograma (ECG) provenientes del dataset clínico MIT-BIH (`data/raw/100.{dat,hea}`). El flujo bifurca la telemetría en una **Batch Layer** (almacenamiento inmutable en archivos JSONL y agregación diaria en PostgreSQL) y una **Speed Layer** (detección de anomalías en tiempo real con un modelo Isolation Forest cargado desde MLflow), integrando ambas vistas en una **Serving Layer** expuesta vía FastAPI y visualizable en Grafana.

| Archivo | Estado de inspección | Rol principal |
|---|---|---|
| `data_sources/sensor_simulador.py` | Inspeccionado y modificado (Reto A) | Fuente de datos: lee MIT-BIH con `wfdb` y publica muestras JSON en Kafka. Ahora soporta parámetros CLI (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), confirmación de envíos y cierre seguro. |
| `streaming/raw_to_datalake.py` | Inspeccionado (sin cambios en Reto A) | Ingestor inmutable: consume `ecg_raw` con `auto_offset_reset='earliest'` y escribe líneas JSONL diarias en `data/datalake/YYYY-MM-DD/raw_ecg.jsonl`. |
| `streaming/anomaly_detector.py` | Inspeccionado (sin cambios en Reto A) | Speed Layer: consume `ecg_raw` con `auto_offset_reset='latest'`, mantiene ventana deslizante de 100 muestras por paciente, carga `model_ecg` de MLflow e inserta resultados en `cardiac_anomalies`. |
| `batch/batch_daily_processor.py` | Inspeccionado (sin cambios en Reto A) | Batch Layer: lee `raw_ecg.jsonl` del día, agrupa por `patient_id` (`count`, `mean`, `max`, `min`) con Pandas y hace `UPSERT` en `vitals_daily_batch`. |
| `serving/query_api.py` | Inspeccionado (sin cambios en Reto A) | Serving Layer: API FastAPI en puerto 8000 con rutas `/`, `/realtime`, `/batch`, `/summary` y `/unified/{patient_id}`. |
| `docker-compose.yml` | Inspeccionado | Define contenedores de infraestructura: `zookeeper`, `kafka`, `init-kafka`, `postgres`, `grafana` y `mlflow`. |
| `tests/test_sensor_simulador.py` | Nuevo (Reto A) | Pruebas unitarias de parseo CLI, validación, límite de muestras, múltiples pacientes y conteo de fallos con productor falso. |
| `batch/train_model.py`, `batch/scheduler.py`, `main_launcher.py`, `clean_project.py` | `PENDIENTE` (confirmados en `git ls-files` y `README.md`, código no inspeccionado en esta iteración) | Entrenamiento MLflow, orquestación periódica batch, GUI de control y limpieza. |

## 2. Diagrama de contenedores y componentes (Vista estática final)

```mermaid
flowchart LR
  RAWDATA[("Dataset MIT-BIH
data/raw/100.{dat,hea}")] --> SIM["data_sources/sensor_simulador.py
(parse_args, run_sensor)
[Mejorado: CLI + acotado + confirmación]"]
  SIM -->|"JSON: patient_id, ecg_value, timestamp
KafkaProducer -> ecg_raw (o --topic)"| KAFKA["Apache Kafka
topic: ecg_raw / ecg_raw_test"]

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
(FastAPI :8000)"]
  PG -->|"Consultas SQL (según README)"| GRAF["Grafana (:3000)"]
```

**Descripción textual:** El flujo inicia en `data_sources/sensor_simulador.py`, que lee el canal 1 del archivo MIT-BIH (`data/raw/100`) y envía mensajes JSON a Kafka. En operación normal (tópico `ecg_raw`), dos consumidores independientes leen el mismo bus: `raw_to_datalake.py` persiste los eventos crudos en el Data Lake diario para que `batch_daily_processor.py` calcule resúmenes diarios en la tabla `vitals_daily_batch` de PostgreSQL; en paralelo, `anomaly_detector.py` aplica inferencia con el modelo `model_ecg` (obtenido de MLflow) sobre ventanas de 100 muestras y escribe en `cardiac_anomalies`. Finalmente, `serving/query_api.py` (y Grafana según configuración del `README.md`) consultan PostgreSQL para exponer las vistas por separado o unificadas en `/unified/{patient_id}`. Con la mejora del Reto A, el simulador puede además dirigir ejecuciones acotadas a un tópico aislado (por ejemplo `ecg_raw_test`) sin afectar a los consumidores de `ecg_raw`.

## 3. Tabla de responsabilidades y contratos

| Elemento | Responsabilidad | Archivo / función | Entrada | Salida |
|---|---|---|---|---|
| Simulador de sensor | Leer ECG del dataset MIT-BIH, validar opciones CLI y publicar telemetría continua o acotada con conteo de confirmaciones/fallos. | `data_sources/sensor_simulador.py` (`parse_args`, `run_sensor`) | `data/raw/100.{dat,hea}` + argumentos CLI / `.env` | Mensajes JSON `{patient_id, ecg_value, timestamp}` en Kafka y resumen en consola. |
| Bus de mensajería | Desacoplar productores y consumidores de la arquitectura Lambda. | `docker-compose.yml` (`kafka`, `zookeeper`, `init-kafka`) | Mensajes en `localhost:9092` (tópicos `ecg_raw`, `vital_signs`, o dinámicos como `ecg_raw_test`) | Eventos consumibles por grupos independientes. |
| Ingestor al Data Lake | Persistir de forma inmutable (append-only) los eventos crudos particionados por fecha. | `streaming/raw_to_datalake.py` (`run_datalake_ingestion`) | Tópico Kafka `ecg_raw` (`earliest`) | Archivo `data/datalake/YYYY-MM-DD/raw_ecg.jsonl`. |
| Procesador Batch | Recalcular métricas diarias agregadas por paciente (`count`, `mean`, `max`, `min`). | `batch/batch_daily_processor.py` (`run_batch_processor`) | `data/datalake/YYYY-MM-DD/raw_ecg.jsonl` | Filas en tabla `vitals_daily_batch` de PostgreSQL. |
| Detector de anomalías (Speed) | Evaluar ventanas de 100 muestras con Isolation Forest para detectar anomalías en tiempo real. | `streaming/anomaly_detector.py` (`load_latest_model`, `DatabaseManager`, `run_anomaly_detector`) | Tópico `ecg_raw` (`latest`) + modelo `model_ecg` de MLflow | Filas en tabla `cardiac_anomalies` de PostgreSQL. |
| API de consulta (Serving) | Exponer vistas Speed, Batch, resumen y Merge clínico por paciente. | `serving/query_api.py` (`get_realtime_view`, `get_batch_view`, `get_summary`, `get_unified_view`) | Consultas HTTP REST en `:8000` + tablas de PostgreSQL | Respuestas JSON estructuradas. |

## 4. Despliegue físico (Dónde se ejecuta cada proceso)

```mermaid
flowchart TB
  subgraph HOST["Equipo local: Windows 11 (10.0.26300.9974) · venv Python 3.12.1"]
    SIM["data_sources/sensor_simulador.py"]
    INGEST["streaming/raw_to_datalake.py"]
    SPEED["streaming/anomaly_detector.py"]
    BATCH["batch/batch_daily_processor.py"]
    API["serving/query_api.py (Uvicorn :8000)"]
    TESTS["tests/test_sensor_simulador.py (unittest)"]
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
(crea topics iniciales)"]
    PG[("postgres
postgres:15 (:5432)")]
    MLF["mlflow
ghcr.io/mlflow/mlflow (:5001->5000)"]
    GRAF["grafana
grafana:10.0.0 (:3000)"]
  end

  SIM & INGEST & SPEED -->|"TCP localhost:9092"| KAFKA
  INIT -->|"kafka:29092"| KAFKA
  KAFKA -->|"zookeeper:2181"| ZK
  SPEED -->|"HTTP localhost:5001"| MLF
  SPEED & BATCH & API -->|"TCP localhost:5432"| PG
  GRAF -->|"postgres:5432"| PG
  SIM & INGEST & BATCH --> FS
```

## 5. Recorrido dinámico (Escenario base y escenario acotado mejorado)

En el **escenario completo de la arquitectura**, una muestra ECG sale de `sensor_simulador.py` hacia `ecg_raw` en Kafka; en paralelo, `raw_to_datalake.py` la guarda en el JSONL diario (que luego agrega `batch_daily_processor.py` en `vitals_daily_batch`) y `anomaly_detector.py` la incorpora a su ventana de 100 muestras para inferir y guardar en `cardiac_anomalies`. Al recibir `GET /unified/{patient_id}`, `query_api.py` consulta ambas tablas en PostgreSQL y fusiona la respuesta.

En el **escenario verificado para el Reto A**, el usuario invoca `sensor_simulador.py` con `--patient-id PRUEBA-A --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test`; el script valida argumentos, lee `data/raw/100`, envía 5 mensajes esperando confirmación de Kafka (`future.get(timeout=10.0)`), detiene el ciclo al alcanzar el límite, ejecuta `flush()`/`close()` y muestra el resumen `Intentadas: 5 | Confirmadas: 5 | Fallidas: 0`.

## 6. Preguntas abiertas verificables en futuras iteraciones

1. **¿Qué ocurre en `/unified/{patient_id}` si `batch_daily_processor.py` nunca se ha ejecutado en una base limpia?** Por inspección de `serving/query_api.py`, la tabla `vitals_daily_batch` solo la crea `batch_daily_processor.py`; si no existe, el `SELECT` en `get_unified_view` lanzaría una excepción capturada por `except Exception as e`, devolviendo HTTP `200` con `{"status": "error", ...}` en lugar de devolver alertas Speed vacías de historial Batch. *Comprobación sugerida:* consultar `/unified/PACIENTE-100` contra una BD sin tabla `vitals_daily_batch`.
2. **¿Cuál es el impacto real en frecuencia efectiva al usar `future.get()` síncrono en modo continuo a 100 Hz (`--interval-seconds 0.01`)?** En la prueba de 5 muestras con pausa de `0.05s` la latencia fue despreciable, pero en ejecuciones largas de alto volumen la latencia de red hacia Kafka se suma a `interval_seconds`. *Comprobación sugerida:* medir tiempo total de 500 muestras contra Kafka con `--interval-seconds 0.01`.
