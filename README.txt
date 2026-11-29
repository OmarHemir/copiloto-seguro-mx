# Copiloto Seguro MX

Aplicación web progresiva (PWA) de navegación, asistencia vial y seguridad preventiva diseñada para carreteras de México.

**Demo en vivo:** https://copiloto-seguro-mx.onrender.com

## Qué resuelve
Ayuda a conductores particulares y de transporte de carga a reducir riesgos en carretera mediante rutas adaptadas a México (cuota vs. libre), evaluación de horarios nocturnos, detección de zonas sin señal, reportes comunitarios en tiempo real y herramientas de auxilio rápido.

## Funciones principales
* **Navegación y costos:** Comparación de rutas pavimentadas (cuota y libre), cálculo estimado de casetas y combustible con descuento automático de autonomía, clima en ruta y Semáforo de Horario Seguro.
* **Seguridad activa:** Rastreo en vivo con detección de detención anómala, botón y frase clave SOS, ficha médica/seguro local para consulta sin señal, recordatorio de fatiga y acceso rápido a 911, 088, 078 y 074.
* **Copiloto IA y comunidad:** Asistente por voz capaz de trazar rutas, modo anti-sueño, radar de peligros por voz, directorio de paraderos seguros y Radio CB anónimo.

## Integración con IBM Bob y watsonx Orchestrate
* **IBM Bob:** Utilizado para analizar `main.py` y generar la capa de integración sin afectar el servidor productivo (`openapi-orchestrate.yaml`, `orchestrate/agent-copiloto.yaml` y el endpoint agregado `GET /orchestrate/estado-carretera`).
* **watsonx Orchestrate:** El agente *Copiloto Seguro MX* (`orchestrate/agent-copiloto.yaml`) consume los endpoints productivos mediante la especificación OpenAPI 3.0.3 (`openapi-orchestrate.yaml`) para consultar estado consolidado de carretera, clima, reportes, paraderos, riesgos para transporte pesado y rutas.

**Prueba rápida del endpoint para Orchestrate:**
`https://copiloto-seguro-mx.onrender.com/orchestrate/estado-carretera?lat=22.275&lng=-97.862`

## Tecnologías
* **Backend:** Python, FastAPI, PostgreSQL (Neon), Render
* **Frontend:** HTML5, CSS3, JavaScript, Leaflet, Web Speech API
* **IA y Orquestación:** IBM Bob, IBM watsonx Orchestrate (OpenAPI 3.0.3)
* **Autenticación:** Google OAuth

## Ejecución local
```bash
pip install -r requirements.txt
uvicorn main:app --reload