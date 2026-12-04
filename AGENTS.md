# Acuerdos para el laboratorio con agentes

## Contexto

Lee `docs/laboratorio_llm/CONTEXTO.md` al comenzar. Comprueba directorio, rama, commit y cambios existentes antes de proponer o editar código. Examina el código fuente y la configuración real del repositorio antes de afirmar qué hace el sistema. Si falta información o un archivo no fue inspeccionado, identifícalo explícitamente como `PENDIENTE`.

## Trabajo

- Realiza únicamente la tarea solicitada y conserva los cambios previos del proyecto (en particular `load_dotenv(override=True)` en los cinco módulos de Python).
- Usa el intérprete (`venv`, Python 3.12.1), la terminal y el entorno confirmados en Windows para este proyecto.
- Antes de modificar código, presenta el plan, el alcance, los archivos afectados y el efecto previsto en las vistas estática, física y dinámica, y espera confirmación.
- Explica el propósito de cada cambio, revisa el diff y ejecuta o indica comprobaciones pertinentes.
- Distingue siempre entre resultado esperado, resultado observado e hipótesis.
- Si una prueba no se ejecutó o depende de infraestructura no ejercitada, decláralo. No inventes mediciones ni afirmes compatibilidad en sistemas operativos no probados.
- Conserva responsabilidades, interfaces, contratos (como el esquema JSON en `ecg_raw` y las rutas de `serving/query_api.py`) y flujos existentes salvo que la mejora acordada autorice explícitamente un cambio.
- No publiques secretos (`.env`, contraseñas, llaves) ni hagas push, borrados de datos o cambios globales del sistema sin solicitud explícita.

## Documentación

Mantén en `docs/laboratorio_llm/` la documentación trazable al código y a ejecuciones reales: conexión del agente, contexto, arquitectura, avance, propuesta, portabilidad, pruebas, inicio rápido, índice de entrega y `REPORTE_INDIVIDUAL.md`.

Al cerrar una sesión, actualiza `docs/laboratorio_llm/CONTEXTO.md` con estado, comandos confirmados, limitaciones y siguiente tarea concreta.
