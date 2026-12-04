# Propuesta de mejora arquitectónica · Reto A (Simulador CLI controlable)

## 1. Problema y evidencia

- **Archivo afectado:** `data_sources/sensor_simulador.py`.
- **Evidencia en el código original (commit `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` + ajuste `load_dotenv(override=True)`):**
  - El encabezado del archivo afirma que el módulo puede escalar ejecutando múltiples instancias con distintos `patient_id`, pero `if __name__ == "__main__": run_sensor()` no admite argumentos de línea de comandos y fija `PACIENTE-100`.
  - El ciclo `while True` no tiene condición de parada controlada y usa `time.sleep(0.01)` fijo, dificultando pruebas cortas o reproducibles.
  - `producer.send(TOPIC_NAME, payload)` no confirma entrega ni separa muestras intentadas de confirmadas o fallidas, y no realiza `flush()`/`close()` al detenerse.
- **Atributo de calidad principal:** **Probabilidad de prueba (Testability)** y **Operabilidad**.

## 2. Alternativas evaluadas y decisión

| Alternativa | Ventaja | Costo / riesgo | Decisión |
|---|---|---|---|
| **Reto A:** Parámetros CLI, envío acotado, confirmación y pruebas unitarias en `sensor_simulador.py` | Cambio aislado a un solo archivo de aplicación; cero dependencias externas nuevas (`argparse`, `unittest`); demostrable con productor falso y con Kafka real en tópico aislado. | Añade espera de confirmación (`future.get`) por envío; no resuelve rutas relativas fuera de la raíz. | **Elegida** por su equilibrio entre valor práctico, bajo riesgo de regresión y facilidad de comprobación. |
| **Reto C:** Endpoints de vivacidad y disponibilidad (`/health/live`, `/health/ready`) en `serving/query_api.py` | Mejora la observabilidad de la Serving Layer y corrige errores devueltos con HTTP 200. | Requiere dobles de prueba de BD/FastAPI y mayor acoplamiento con el estado de tablas en PostgreSQL. | **Descartada** para esta iteración acotada; queda como mejora recomendada futura. |
| **Reto B:** Resolución portable de rutas relativas (`data/raw`, `data/datalake`) | Evita fallos al ejecutar scripts desde subcarpetas. | Tocaría varios archivos transversales y es menos demostrativo de escenarios de flujo Lambda que controlar el productor. | **Descartada** para esta iteración. |

**Elección confirmada:** Reto A, elegido por ser una mejora limpia, sin dependencias nuevas, completamente comprobable en el entorno local actual y respetuosa con todos los contratos de la arquitectura Lambda.

## 3. Escenario de atributo de calidad

| Elemento | Definición |
|---|---|
| **Fuente** | Estudiante o desarrollador que ejecuta pruebas o demos locales. |
| **Estímulo** | Invocación de `data_sources/sensor_simulador.py` con argumentos CLI válidos (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`) o inválidos (`--max-samples 0`). |
| **Entorno** | Windows 11 con Python 3.12.1 (`venv`), tanto en pruebas unitarias sin Kafka como en integración con Kafka en Docker (`localhost:9092`). |
| **Elemento afectado** | Módulo fuente `data_sources/sensor_simulador.py`. |
| **Respuesta** | Valida argumentos antes de conectar a Kafka; si son inválidos aborta con mensaje claro; si son válidos transmite exactamente hasta `--max-samples`, contabiliza intentadas/confirmadas/fallidas y libera el productor (`flush`/`close`). |
| **Medida de respuesta** | 100% de las 6 pruebas unitarias en verde; error claro en argumentos inválidos; 5 de 5 muestras confirmadas con 0 fallos para `PRUEBA-A` y `PRUEBA-B` en `ecg_raw_test` sin modificar código. |

## 4. Alcance, exclusiones y contratos preservados

- **Incluye:** Parseo y validación CLI en `data_sources/sensor_simulador.py`, soporte de inyección de `producer`/`signals`/`sleep_fn` en `run_sensor` para pruebas unitarias, confirmación de envíos, cierre ordenado y suite `tests/test_sensor_simulador.py`.
- **Exclusiones:** No se alteran `streaming/raw_to_datalake.py`, `streaming/anomaly_detector.py`, `batch/batch_daily_processor.py`, `serving/query_api.py`, `docker-compose.yml`, el modelo MLflow ni las rutas relativas de `RECORD_PATH`.
- **Contratos conservados:**
  - Ejecución sin argumentos mantiene `patient_id="PACIENTE-100"`, modo continuo, `interval_seconds=0.01` y tópico `ecg_raw` (o `KAFKA_TOPIC_RAW`).
  - Esquema del payload JSON inalterado: `{"patient_id": str, "ecg_value": float, "timestamp": str (ISO-8601)}`.
  - Carga de variables de entorno con `load_dotenv(override=True)` preservada.

## 5. Efecto por vista arquitectónica

- **Vista estática:** `data_sources/sensor_simulador.py` añade funciones de parseo/validación y se incorpora `tests/test_sensor_simulador.py` como verificación externa. Ninguna dependencia entre capas Lambda cambia.
- **Vista física:** Sin cambios en nodos, contenedores ni puertos.
- **Vista dinámica:** Se incorpora un recorrido acotado con fin determinista, acuse de recibo del broker por mensaje y opción de tópico aislado para demos.

## 6. Estado final de la propuesta

- **Implementado:** Sí (`data_sources/sensor_simulador.py` y `tests/test_sensor_simulador.py`).
- **Verificado:** Sí — 6 pruebas unitarias (`OK`), prueba CLI de error (`--max-samples 0`) y 2 ejecuciones reales contra Kafka en Docker (`PRUEBA-A` y `PRUEBA-B` sobre `ecg_raw_test`).
- **Pendiente / fuera de alcance:** Prueba de lectura por un consumidor dedicado sobre `ecg_raw_test` y medición de rendimiento en modo continuo prolongado a 100 Hz.
