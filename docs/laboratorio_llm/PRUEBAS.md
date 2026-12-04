# Registro de pruebas y comprobaciones

Todas las pruebas se ejecutaron el **2026-12-03** desde la raíz del repositorio (`C:\Users\asafn\projects\college\lambda-architecture`) en Windows 11 (`10.0.26300.9974`), con entorno virtual `venv` (`Python 3.12.1`), Docker `29.10.1` y Docker Compose `v5.8.1`.

## 1. Pruebas unitarias automatizadas (con productor falso — sin dependencia de Kafka)

- **Archivo de pruebas:** `tests/test_sensor_simulador.py`
- **Comando:**
  ```cmd
  python -m unittest discover -s tests -v
  ```
- **Alcance validado:**
  1. `test_parse_args_defaults_preserve_original_behavior`: verifica valores por defecto (`PACIENTE-100`, `max_samples=None`, `interval_seconds=0.01`, tópico `ecg_raw`).
  2. `test_parse_args_custom_cli_values`: verifica parseo de `--patient-id`, `--max-samples`, `--interval-seconds` y `--topic`.
  3. `test_parse_args_rejects_invalid_values`: verifica rechazo de `0`, `-5`, `abc`, `-0.1`, `nan`, texto vacío o espacios.
  4. `test_run_sensor_respects_max_samples_and_releases_resources`: verifica detención exacta en 5 muestras (incluso haciendo ciclo sobre señal corta de 3 elementos), 4 pausas entre muestras y ejecución de `flush()` y `close()`.
  5. `test_run_sensor_supports_distinct_patients_without_editing_code`: verifica envío para `PACIENTE-101` y `PACIENTE-202` sin editar código.
  6. `test_run_sensor_distinguishes_attempted_confirmed_and_failed`: simula fallos en intentos 2 y 4 comprobando `attempted=5`, `confirmed=3`, `failed=2` y cierre limpio.
- **Resultado observado:**
  ```text
  Ran 6 tests in 0.020s

  OK
  ```
- **Límite de esta prueba:** Utiliza `FakeProducer` y `FakeFuture`; valida lógica CLI, límites, conteo y liberación de recursos, **pero no demuestra conectividad ni entrega real al broker Kafka**.

## 2. Comprobación manual CLI de validación de error

- **Comando:**
  ```cmd
  python data_sources/sensor_simulador.py --max-samples 0
  ```
- **Resultado esperado:** Rechazo inmediato antes de intentar conectar a Kafka, mostrando mensaje claro de uso/error.
- **Resultado observado:**
  ```text
  usage: sensor_simulador.py [-h] [--patient-id PATIENT_ID] [--max-samples MAX_SAMPLES] [--interval-seconds INTERVAL_SECONDS] [--topic TOPIC]
  sensor_simulador.py: error: argument --max-samples: --max-samples debe ser un número entero mayor que 0.
  ```
- **Estado:** **PASA**.

## 3. Pruebas de integración acotadas contra Kafka real en Docker

- **Precondición verificada:** `docker ps` mostró `lambda-architecture-kafka-1` y `lambda-architecture-zookeeper-1` en estado `Up 6 hours`.
- **Aislamiento:** Se utilizó `--topic ecg_raw_test` para evitar contaminar el tópico operativo `ecg_raw`.

### Caso 3A — Paciente `PRUEBA-A`
- **Comando:**
  ```cmd
  python data_sources/sensor_simulador.py --patient-id PRUEBA-A --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test
  ```
- **Resultado observado:**
  ```text
  [DATA SOURCE] Iniciando simulador de sensor para PRUEBA-A (tópico=ecg_raw_test, max_samples=5, intervalo=0.05s)...
  Conectado al broker en localhost:9092.
  Cargando dataset clínico desde: data/raw/100
  Iniciando transmisión de telemetría en modo acotado (5 muestras)...
  [DATA SOURCE] Límite de 5 muestras alcanzado. Finalizando...
  [DATA SOURCE] Resumen final | Paciente: PRUEBA-A | Tópico: ecg_raw_test | Intentadas: 5 | Confirmadas: 5 | Fallidas: 0
  ```
- **Estado:** **PASA**.

### Caso 3B — Paciente `PRUEBA-B` (sin editar código)
- **Comando:**
  ```cmd
  python data_sources/sensor_simulador.py --patient-id PRUEBA-B --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test
  ```
- **Resultado observado:**
  ```text
  [DATA SOURCE] Iniciando simulador de sensor para PRUEBA-B (tópico=ecg_raw_test, max_samples=5, intervalo=0.05s)...
  Conectado al broker en localhost:9092.
  Cargando dataset clínico desde: data/raw/100
  Iniciando transmisión de telemetría en modo acotado (5 muestras)...
  [DATA SOURCE] Límite de 5 muestras alcanzado. Finalizando...
  [DATA SOURCE] Resumen final | Paciente: PRUEBA-B | Tópico: ecg_raw_test | Intentadas: 5 | Confirmadas: 5 | Fallidas: 0
  ```
- **Estado:** **PASA**.

## 4. Limitaciones y comprobaciones NO realizadas

- **Consumidores downstream (`NO PROBADO` en esta corrida):** No se lanzó un consumidor de Kafka leyendo `ecg_raw_test` para inspeccionar los bytes deserializados, ni se ejecutó la cadena completa `raw_to_datalake.py` -> `batch_daily_processor.py` -> `anomaly_detector.py` -> `query_api.py` durante estas corridas de prueba. Lo demostrado con Kafka real es la lectura real de `data/raw/100`, la conexión al broker en `localhost:9092`, la confirmación de entrega por parte de Kafka (`future.get`) y la terminación controlada.
- **Ejecución continua prolongada (`NO PROBADO`):** No se midió la tasa efectiva en ejecuciones largas a 100 Hz con confirmación síncrona.
- **Ejecución desde directorios distintos a la raíz (`NO PROBADO` / fuera de alcance):** `RECORD_PATH = "data/raw/100"` requiere ubicarse en la raíz del proyecto.
