mod dag;
mod executor;

use anyhow::Result;
use crate::executor::FlowExecutor;

#[tokio::main]
async fn main() -> Result<()> {
    println!("🚀 Starting bgustflow (Workflow & Agent Orchestrator)...");

    // Definición de flujo YAML de prueba
    let test_yaml = r#"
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
"#;

    // Inicializar ejecutor (None para base de datos en prueba local offline)
    let mut executor = FlowExecutor::new("legal_processing_pipeline".to_string(), None);

    executor.run_flow(test_yaml).await?;

    println!("🎉 bgustflow test run finished successfully!");
    Ok(())
}
