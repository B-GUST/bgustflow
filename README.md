# bgustflow 🚀

**El Motor de Orquestación de Workflows y Autómatas del Ecosistema BGUST.**

`bgustflow` es un motor de ejecución y orquestación de flujos de trabajo (workflows) asíncronos basado en Grafos Acíclicos Dirigidos (DAG). Está diseñado específicamente para consumir y coordinar modelos entrenados en `bgusttrainer`, realizar transformaciones ETL y ejecutar acciones automatizadas de forma declarativa mediante archivos de configuración YAML.

---

## 🌟 Características Clave

*   **Definición Declarativa (YAML):** Configura nodos de procesamiento y sus conexiones mediante archivos YAML simples y legibles.
*   **Orquestación Basada en DAG (petgraph):** Construye y ordena topológicamente el flujo de ejecución usando la biblioteca `petgraph` en Rust, detectando ciclos y dependencias de forma robusta.
*   **Persistencia de Checkpoints (SurrealDB):** Guarda de forma automática el estado de la ejecución (Started, Running, Completed, Failed) y los datos de contexto en checkpoints dentro de `SurrealDB`.
*   **Nodos de Tareas Integrados:**
    *   `WebhookTrigger`: Punto de entrada que inicializa el contexto con la carga útil recibida.
    *   `ForgeModelNode`: Permite consumir de forma nativa modelos entrenados localmente (BERT, Mamba, ISA, etc.) de la forja.
    *   `ETLNode`: Realiza tareas de filtrado y limpieza de datos estructurados.
    *   `APIAction`: Realiza llamadas HTTP (GET/POST) externas compartiendo el contexto de ejecución.
    *   `SMTPAction`: Simula u orquesta el envío de correos electrónicos informando el estado.

---

## 🏗️ Arquitectura de Ejecución

```
      [ Definición YAML ]
               │
               ▼
       [ Parser de Flujo ]
               │
               ▼
     [ Orquestador de DAG ]
  - Ordenación Topológica (petgraph)
               │
               ├─────────────────────────┐
               ▼                         ▼
      [ Executor de Nodos ]      [ Checkpoints DB ]
      - WebhookTrigger           - SurrealDB (Estado,
      - ForgeModelNode             Contexto y Errores)
      - ETLNode
      - APIAction
      - SMTPAction
```

---

## 🚀 Requisitos e Instalación

### Requisitos Previos

*   [Rust](https://rustup.rs/) (Edición 2021)
*   Instancia de SurrealDB en ejecución (para persistencia de checkpoints opcional)

### Pasos

1.  **Clonar el repositorio:**
    ```bash
    git clone https://github.com/B-GUST/bgustflow.git
    cd bgustflow
    ```

2.  **Compilar el motor:**
    ```bash
    cargo build --release
    ```

---

## 🛠️ Configuración de un Workflow (Ejemplo)

Los flujos se definen de la siguiente manera en archivos YAML:

```yaml
id: "legal_processing_pipeline"
nodes:
  - id: "incoming_webhook"
    node_type: "WebhookTrigger"
    config:
      document_id: "law_doc_v2"
      user: "august"
  - id: "query_local_model"
    node_type: "ForgeModelNode"
    config:
      model_type: "BERT"
      project_id: "bertlegal"
  - id: "clean_data"
    node_type: "ETLNode"
    config:
      filter_column: "jurisdiction"
  - id: "send_report"
    node_type: "SMTPAction"
    config:
      to: "admin@bgust.corp"
      subject: "Pipeline Legal Completado"
edges:
  - from: "incoming_webhook"
    to: "query_local_model"
  - from: "query_local_model"
    to: "clean_data"
  - from: "clean_data"
    to: "send_report"
```

Para probar la ejecución local offline:
```bash
cargo run --release
```

---

## 📜 Licencia

Este proyecto se distribuye bajo una **licencia dual**:

```
SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Commercial
```

*   **GNU AGPL v3.0** (texto íntegro en [`LICENSE`](LICENSE)) — copyleft con cláusula de red: si modificas `bgustflow` y lo ofreces por red, debes publicar el código fuente de tu versión modificada.
*   **Licencia Comercial B-GUST** (texto en [`COMMERCIAL_LICENSE.md`](COMMERCIAL_LICENSE.md)) — permite uso propietario, SaaS/gestión a terceros y distribución sin publicar modificaciones.

Puedes elegir la que se adapte a tu caso. La atribución y la expresión SPDX completa se detallan en [`NOTICE`](NOTICE). Para contratar la licencia comercial: <services@bgustops.com>.
